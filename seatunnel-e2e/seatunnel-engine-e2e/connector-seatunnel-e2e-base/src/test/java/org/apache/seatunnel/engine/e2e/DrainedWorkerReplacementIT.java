/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.DeployTaskOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.serialization.Data;
import io.restassured.RestAssured;
import io.restassured.config.HttpClientConfig;
import io.restassured.path.json.JsonPath;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static io.restassured.RestAssured.given;

/**
 * Multi-worker integration test verifying the operational recovery lifecycle for {@code
 * WORKER_DRAINING}:
 *
 * <ol>
 *   <li>Healthy streaming job runs on Worker B while Worker A runs a deployed task.
 *   <li>A controlled {@code Task#close()} failure on Worker A transitions Worker A to {@code
 *       WORKER_DRAINING} with {@code retryCount == 0}.
 *   <li>Worker A rejects new allocations, ignores {@code reset()}, advertises zero free capacity
 *       even for its unused slot, and keeps a newly submitted two-slot job {@code PENDING}.
 *   <li>Worker B remains healthy and its running job is unaffected throughout Worker A's drain and
 *       replacement.
 *   <li>Shutting down drained Worker A and starting a replacement worker at the same address
 *       restores cluster capacity, schedules the waiting job onto fresh slot sequences, and rejects
 *       replayed releases carrying the drained allocation's old sequence.
 * </ol>
 */
@Slf4j
public class DrainedWorkerReplacementIT {

    private static final String TWO_SLOT_CONF =
            "/worker-rejoin/stream_fake_to_console_two_slots.conf";

    private static final int MASTER_PORT = 5813;
    private static final int WORKER_A_PORT = 5814;
    private static final int WORKER_B_PORT = 5815;
    private static final int WORKER_SLOT_NUM = 2;

    private static final long STATE_TIMEOUT_SECONDS = 180;
    private static final long JOB_CONTROL_TIMEOUT_SECONDS = 60;
    private static final int HTTP_CONNECT_TIMEOUT_MILLIS = 3000;
    private static final int HTTP_READ_TIMEOUT_MILLIS = 10000;

    private static final ConcurrentHashMap<String, TaskHooks> TASK_HOOKS =
            new ConcurrentHashMap<>();

    private HazelcastInstanceImpl masterNode;
    private HazelcastInstanceImpl workerA;
    private HazelcastInstanceImpl workerB;
    private SeaTunnelClient engineClient;
    private SeaTunnelConfig masterConfig;
    private String workerResourceUrl;
    private String hookKey;
    private final List<ClientJobProxy> submittedJobs = new ArrayList<>();

    @BeforeEach
    public void setUp() {
        String clusterName = TestUtils.getClusterName("DrainedWorkerReplacementIT");
        int httpPort = TestUtils.getAvailablePort(1);
        hookKey = UUID.randomUUID().toString();

        masterConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        masterConfig.getHazelcastConfig().setClusterName(clusterName);
        masterConfig.getHazelcastConfig().getNetworkConfig().setPort(MASTER_PORT);
        masterConfig.getHazelcastConfig().getNetworkConfig().setPortAutoIncrement(false);
        masterConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        masterConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        masterConfig.getEngineConfig().getHttpConfig().setEnableDynamicPort(false);
        masterConfig.getEngineConfig().getHttpConfig().setPort(httpPort);
        masterConfig.getEngineConfig().getHttpConfig().setContextPath("/seatunnel");
        workerResourceUrl =
                "http://127.0.0.1:"
                        + httpPort
                        + masterConfig.getEngineConfig().getHttpConfig().getContextPath()
                        + RestConstant.REST_URL_WORKER_RESOURCES;

        masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
        workerB = startWorker(WORKER_B_PORT, WORKER_SLOT_NUM);

        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(clusterName);
        engineClient = new SeaTunnelClient(clientConfig);
    }

    @AfterEach
    public void tearDown() {
        TaskHooks hooks = hookKey == null ? null : TASK_HOOKS.remove(hookKey);
        if (hooks != null) {
            hooks.allowClose.countDown();
            hooks.stopTask.countDown();
        }
        for (ClientJobProxy job : submittedJobs) {
            try {
                if (!jobStatusWithDeadline(job).isEndState()) {
                    cancelJobWithDeadline(job);
                }
            } catch (Throwable t) {
                log.warn("Failed to cancel job {}: {}", job.getJobId(), t.getMessage());
            }
        }
        submittedJobs.clear();
        closeQuietly(engineClient);
        shutdownQuietly(workerA);
        shutdownQuietly(workerB);
        shutdownQuietly(masterNode);
    }

    @Test
    public void testDrainedWorkerReplacementRestoresClusterCapacityWithoutReusingOldSlot()
            throws Exception {
        // 1. Worker B registers and hosts a valid streaming job owning both of its fixed slots.
        WorkerSnapshot initialB =
                awaitSnapshot(
                        "worker B to register with two free fixed slots",
                        snapshot ->
                                snapshot.available
                                        && snapshot.workers.size() == 1
                                        && snapshot.hasWorkerCounts(
                                                WORKER_B_PORT, WORKER_SLOT_NUM, 2, 0));
        String workerBAddr = initialB.workerOnPort(WORKER_B_PORT).address;

        ClientJobProxy healthyJobB = submit(TWO_SLOT_CONF, "healthy-job-on-worker-b");
        long jobBId = healthyJobB.getJobId();
        awaitJobStatus(healthyJobB, JobStatus.RUNNING);
        awaitSnapshot(
                "worker B to hold both slots for jobB",
                snapshot -> snapshot.hasWorkerOwning(WORKER_B_PORT, WORKER_SLOT_NUM, 0, 2, jobBId));

        // 2. Worker A joins with two free fixed slots.
        workerA = startWorker(WORKER_A_PORT, WORKER_SLOT_NUM);
        Address workerAAddress = workerA.getCluster().getLocalMember().getAddress();
        awaitSnapshot(
                "both workers to register with worker A free",
                snapshot ->
                        snapshot.workers.size() == 2
                                && snapshot.hasWorkerOwning(
                                        WORKER_B_PORT, WORKER_SLOT_NUM, 0, 2, jobBId)
                                && snapshot.hasWorkerCounts(WORKER_A_PORT, WORKER_SLOT_NUM, 2, 0));

        // 3. Allocate a slot on Worker A and deploy a task whose close() fails deterministically.
        TaskHooks hooks = new TaskHooks();
        TASK_HOOKS.put(hookKey, hooks);
        long failingJobId = 900_000_001L;
        long failingExecutionId = 900_000_002L;
        SlotAndWorkerProfile requested =
                (SlotAndWorkerProfile)
                        NodeEngineUtil.sendOperationToMemberNode(
                                        masterNode.node.getNodeEngine(),
                                        new RequestSlotOperation(
                                                failingJobId, new ResourceProfile()),
                                        workerAAddress)
                                .join();
        SlotProfile drainedSlotA = requested.getSlotProfile();
        Assertions.assertNotNull(drainedSlotA, "worker A must grant a slot before draining");
        String oldSequence = drainedSlotA.getSequence();
        int oldSlotId = drainedSlotA.getSlotID();

        Data deployData = buildFailingCloseDeployData(failingJobId, failingExecutionId, hookKey);
        TaskDeployState deployState =
                (TaskDeployState)
                        NodeEngineUtil.sendOperationToMemberNode(
                                        masterNode.node.getNodeEngine(),
                                        new DeployTaskOperation(drainedSlotA, deployData),
                                        workerAAddress)
                                .join();
        Assertions.assertTrue(deployState.isSuccess(), "task deployment on worker A must succeed");
        Assertions.assertTrue(
                hooks.started.await(30, TimeUnit.SECONDS),
                "task on worker A must start before release");

        // Trigger real slot release via ReleaseSlotOperation and hold inside close().
        NodeEngineUtil.sendOperationToMemberNode(
                        masterNode.node.getNodeEngine(),
                        new ReleaseSlotOperation(failingJobId, drainedSlotA),
                        workerAAddress)
                .join();
        Assertions.assertTrue(
                hooks.closeEntered.await(30, TimeUnit.SECONDS),
                "task on worker A must enter close() on slot release");

        DefaultSlotService slotServiceA = slotServiceOf(workerA);
        Assertions.assertFalse(
                slotServiceA.isDraining(),
                "worker A must not drain while cleanup is still running");

        // Unblock close() so it throws IOException and triggers non-retryable WORKER_DRAINING.
        hooks.allowClose.countDown();

        // 4. Verify Worker A enters WORKER_DRAINING and refuses allocations and reset.
        Awaitility.await("worker A to enter WORKER_DRAINING")
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .until(slotServiceA::isDraining);

        Assertions.assertEquals(1, slotServiceA.getFailedSlotReleases().size());
        DefaultSlotService.FailedSlotRelease failedRelease =
                slotServiceA.getFailedSlotReleases().get(0);
        Assertions.assertEquals(failingJobId, failedRelease.getJobId());
        Assertions.assertEquals(oldSlotId, failedRelease.getSlotId());
        Assertions.assertEquals(oldSequence, failedRelease.getSequence());
        Assertions.assertEquals(0, failedRelease.getRetryCount());
        Assertions.assertEquals(
                DefaultSlotService.SlotReleaseState.WORKER_DRAINING, failedRelease.getState());
        Assertions.assertTrue(
                failedRelease.getRootFailure()
                        instanceof TaskExecutionService.NonRetryableCleanupException);
        Assertions.assertTrue(failedRelease.getRootFailure().getCause() instanceof IOException);
        Assertions.assertEquals(
                "simulated task close failure",
                failedRelease.getRootFailure().getCause().getSuppressed()[0].getMessage());

        // 5. Worker A rejects direct slot requests, refuses reset, and advertises zero free slots.
        Assertions.assertNull(
                slotServiceA.requestSlot(failingJobId + 1, new ResourceProfile()).getSlotProfile(),
                "drained worker A must reject new slot requests");
        slotServiceA.reset();
        Assertions.assertTrue(slotServiceA.isDraining(), "reset() must not clear WORKER_DRAINING");
        awaitSnapshot(
                "master to observe worker A advertising zero free slots",
                snapshot ->
                        snapshot.workers.size() == 2
                                && snapshot.hasWorkerCounts(WORKER_A_PORT, 0, 0, 0)
                                && snapshot.hasWorkerOwning(
                                        WORKER_B_PORT, WORKER_SLOT_NUM, 0, 2, jobBId));

        // 6. A new two-slot job stays PENDING while Worker A is drained and Worker B stays healthy.
        ClientJobProxy waitingJob = submit(TWO_SLOT_CONF, "waiting-job-after-worker-a-drain");
        long waitingJobId = waitingJob.getJobId();
        Awaitility.await("waiting job to remain PENDING while worker A is drained")
                .atMost(15, TimeUnit.SECONDS)
                .during(3, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(JobStatus.PENDING, waitingJob.getJobStatus());
                            Assertions.assertEquals(JobStatus.RUNNING, healthyJobB.getJobStatus());
                            Assertions.assertEquals(
                                    0, slotServiceA.getWorkerProfile().getAssignedSlots().length);
                        });

        // 7. Operator replaces drained Worker A safely; Worker B stays healthy throughout.
        workerA.shutdown();
        workerA = null;
        awaitSnapshot(
                "master to remove drained worker A while keeping worker B",
                snapshot ->
                        snapshot.workers.size() == 1
                                && snapshot.hasWorkerOwning(
                                        WORKER_B_PORT, WORKER_SLOT_NUM, 0, 2, jobBId));
        Assertions.assertEquals(JobStatus.RUNNING, healthyJobB.getJobStatus());
        Assertions.assertEquals(JobStatus.PENDING, waitingJob.getJobStatus());

        // 8. Start replacement Worker A at the same port/address and verify capacity recovery.
        workerA = startWorker(WORKER_A_PORT, WORKER_SLOT_NUM);
        Address replacementAddress = workerA.getCluster().getLocalMember().getAddress();
        DefaultSlotService replacementSlotService = slotServiceOf(workerA);
        Assertions.assertFalse(replacementSlotService.isDraining());
        Assertions.assertTrue(replacementSlotService.getFailedSlotReleases().isEmpty());

        // 9-10. Resource manager recognizes restored capacity and schedules the waiting job.
        awaitJobStatus(waitingJob, JobStatus.RUNNING);
        awaitSnapshot(
                "replacement worker A to host the waiting job with restored capacity",
                snapshot ->
                        snapshot.workers.size() == 2
                                && snapshot.hasWorkerOwning(
                                        WORKER_A_PORT, WORKER_SLOT_NUM, 0, 2, waitingJobId)
                                && snapshot.hasWorkerOwning(
                                        WORKER_B_PORT, WORKER_SLOT_NUM, 0, 2, jobBId));
        Assertions.assertEquals(workerBAddr, initialB.workerOnPort(WORKER_B_PORT).address);

        // 11. Verify no stale sequence from drained Worker A is reused and stale release is safe.
        SlotProfile[] replacementAssigned =
                replacementSlotService.getWorkerProfile().getAssignedSlots();
        Assertions.assertEquals(2, replacementAssigned.length);
        for (SlotProfile slot : replacementAssigned) {
            Assertions.assertNotEquals(
                    oldSequence,
                    slot.getSequence(),
                    "replacement worker must not reuse the drained allocation sequence");
        }

        NodeEngineUtil.sendOperationToMemberNode(
                        masterNode.node.getNodeEngine(),
                        new ReleaseSlotOperation(failingJobId, drainedSlotA),
                        replacementAddress)
                .join();
        Assertions.assertEquals(JobStatus.RUNNING, waitingJob.getJobStatus());
        Assertions.assertEquals(JobStatus.RUNNING, healthyJobB.getJobStatus());
        Assertions.assertEquals(
                2, replacementSlotService.getWorkerProfile().getAssignedSlots().length);

        cancelJobWithDeadline(waitingJob);
        cancelJobWithDeadline(healthyJobB);
        awaitJobStatus(waitingJob, JobStatus.CANCELED);
        awaitJobStatus(healthyJobB, JobStatus.CANCELED);
        awaitSnapshot(
                "both workers to restore full free capacity after cancellation",
                snapshot ->
                        snapshot.workers.size() == 2
                                && snapshot.hasWorkerCounts(WORKER_A_PORT, WORKER_SLOT_NUM, 2, 0)
                                && snapshot.hasWorkerCounts(WORKER_B_PORT, WORKER_SLOT_NUM, 2, 0));
    }

    private Data buildFailingCloseDeployData(long jobId, long executionId, String key) {
        TaskGroupLocation location = new TaskGroupLocation(jobId, 1, 1);
        FailingCloseTask task = new FailingCloseTask(1L, key);
        Data taskData = masterNode.node.getSerializationService().toData(task);
        TaskGroupImmutableInformation info =
                new TaskGroupImmutableInformation(
                        jobId,
                        executionId,
                        TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                        location,
                        "drained-worker-failing-close",
                        Collections.singletonList(taskData),
                        Collections.singletonList(Collections.emptySet()),
                        Collections.singletonList(Collections.emptySet()));
        return masterNode.node.getSerializationService().toData(info);
    }

    private HazelcastInstanceImpl startWorker(int port, int slotNum) {
        SeaTunnelConfig workerConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        workerConfig
                .getHazelcastConfig()
                .setClusterName(masterConfig.getHazelcastConfig().getClusterName());
        workerConfig.getHazelcastConfig().getNetworkConfig().setPort(port);
        workerConfig.getHazelcastConfig().getNetworkConfig().setPortAutoIncrement(false);
        JoinConfig join = workerConfig.getHazelcastConfig().getNetworkConfig().getJoin();
        join.getTcpIpConfig().setMembers(Collections.singletonList("localhost:" + MASTER_PORT));
        workerConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(slotNum);
        workerConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        final HazelcastInstanceImpl[] holder = new HazelcastInstanceImpl[1];
        Awaitility.await("start worker on port " + port)
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(250, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .until(
                        () -> {
                            holder[0] =
                                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                                            workerConfig);
                            return holder[0] != null;
                        });
        return holder[0];
    }

    private static DefaultSlotService slotServiceOf(HazelcastInstanceImpl node) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return (DefaultSlotService) server.getSlotService();
    }

    private ClientJobProxy submit(String confResource, String jobName) throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobExecutionEnvironment environment =
                engineClient.createExecutionContext(
                        TestUtils.getResource(confResource), jobConfig, masterConfig);
        ExecutorService executor = controlExecutor();
        try {
            Future<ClientJobProxy> submission = executor.submit(environment::execute);
            ClientJobProxy job = submission.get(JOB_CONTROL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            submittedJobs.add(job);
            return job;
        } finally {
            executor.shutdownNow();
        }
    }

    private void cancelJobWithDeadline(ClientJobProxy job) throws Exception {
        ExecutorService executor = controlExecutor();
        try {
            executor.submit(job::cancelJob).get(JOB_CONTROL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private JobStatus jobStatusWithDeadline(ClientJobProxy job) throws Exception {
        ExecutorService executor = controlExecutor();
        try {
            return executor.submit(job::getJobStatus)
                    .get(JOB_CONTROL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private void awaitJobStatus(ClientJobProxy job, JobStatus expected) {
        Awaitility.await("job " + job.getJobId() + " to reach " + expected)
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> expected.equals(job.getJobStatus()));
    }

    private WorkerSnapshot awaitSnapshot(String description, Predicate<WorkerSnapshot> condition) {
        final WorkerSnapshot[] latest = new WorkerSnapshot[1];
        Awaitility.await(description)
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .until(
                        () -> {
                            latest[0] = fetchSnapshot();
                            return condition.test(latest[0]);
                        });
        return latest[0];
    }

    private WorkerSnapshot fetchSnapshot() {
        String body =
                given().config(
                                RestAssured.config()
                                        .httpClient(
                                                HttpClientConfig.httpClientConfig()
                                                        .setParam(
                                                                "http.connection.timeout",
                                                                HTTP_CONNECT_TIMEOUT_MILLIS)
                                                        .setParam(
                                                                "http.socket.timeout",
                                                                HTTP_READ_TIMEOUT_MILLIS)))
                        .get(workerResourceUrl)
                        .then()
                        .statusCode(200)
                        .extract()
                        .asString();
        JsonPath json = JsonPath.from(body);
        boolean available = json.getBoolean("available");
        List<Map<String, Object>> rawWorkers = json.getList("workers");
        List<WorkerEntry> entries = new ArrayList<>();
        if (rawWorkers != null) {
            for (Map<String, Object> raw : rawWorkers) {
                List<Long> jobIds = new ArrayList<>();
                Object rawJobs = raw.get("runningJobIds");
                if (rawJobs instanceof List) {
                    for (Object id : (List<?>) rawJobs) {
                        jobIds.add(((Number) id).longValue());
                    }
                }
                entries.add(
                        new WorkerEntry(
                                String.valueOf(raw.get("address")),
                                ((Number) raw.get("totalSlots")).intValue(),
                                ((Number) raw.get("freeSlots")).intValue(),
                                ((Number) raw.get("usedSlots")).intValue(),
                                Boolean.TRUE.equals(raw.get("dynamicSlot")),
                                jobIds));
            }
        }
        return new WorkerSnapshot(available, entries);
    }

    private static ExecutorService controlExecutor() {
        return Executors.newSingleThreadExecutor(
                runnable -> {
                    Thread thread = new Thread(runnable, "drained-worker-it-rpc");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    private static void closeQuietly(SeaTunnelClient client) {
        if (client != null) {
            try {
                client.close();
            } catch (Throwable t) {
                log.warn("Client close failed: {}", t.getMessage());
            }
        }
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node != null) {
            try {
                node.shutdown();
            } catch (Throwable t) {
                log.warn("Node shutdown failed: {}", t.getMessage());
            }
        }
    }

    private static final class TaskHooks {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch closeEntered = new CountDownLatch(1);
        private final CountDownLatch allowClose = new CountDownLatch(1);
        private final CountDownLatch stopTask = new CountDownLatch(1);
    }

    public static final class FailingCloseTask implements Task {
        private static final long serialVersionUID = 1L;
        private final long taskId;
        private final String hookKey;

        public FailingCloseTask(long taskId, String hookKey) {
            this.taskId = taskId;
            this.hookKey = hookKey;
        }

        @NonNull @Override
        public ProgressState call() throws InterruptedException {
            TaskHooks hooks = TASK_HOOKS.get(hookKey);
            if (hooks != null) {
                hooks.started.countDown();
                hooks.stopTask.await();
            }
            return ProgressState.MADE_PROGRESS;
        }

        @Override
        public void close() throws IOException {
            TaskHooks hooks = TASK_HOOKS.get(hookKey);
            if (hooks != null) {
                hooks.closeEntered.countDown();
                try {
                    if (!hooks.allowClose.await(30, TimeUnit.SECONDS)) {
                        throw new IOException("timed out waiting to finish simulated close");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted during simulated close", e);
                }
            }
            // An interrupted queue drain must not hide a subsequent writer close failure.
            IOException interrupted =
                    new IOException(new InterruptedException("queue drain cancelled"));
            interrupted.addSuppressed(new IOException("simulated task close failure"));
            throw interrupted;
        }

        @NonNull @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public boolean isThreadsShare() {
            return false;
        }
    }

    private static final class WorkerSnapshot {
        private final boolean available;
        private final List<WorkerEntry> workers;

        private WorkerSnapshot(boolean available, List<WorkerEntry> workers) {
            this.available = available;
            this.workers = workers;
        }

        private WorkerEntry workerOnPort(int port) {
            String suffix = ":" + port;
            for (WorkerEntry entry : workers) {
                if (entry.address != null && entry.address.endsWith(suffix)) {
                    return entry;
                }
            }
            return null;
        }

        private boolean hasWorkerCounts(int port, int total, int free, int used) {
            WorkerEntry entry = workerOnPort(port);
            return entry != null
                    && !entry.dynamicSlot
                    && entry.totalSlots == total
                    && entry.freeSlots == free
                    && entry.usedSlots == used;
        }

        private boolean hasWorkerOwning(int port, int total, int free, int used, long jobId) {
            WorkerEntry entry = workerOnPort(port);
            return entry != null
                    && !entry.dynamicSlot
                    && entry.totalSlots == total
                    && entry.freeSlots == free
                    && entry.usedSlots == used
                    && entry.runningJobIds.equals(Collections.singletonList(jobId));
        }
    }

    private static final class WorkerEntry {
        private final String address;
        private final int totalSlots;
        private final int freeSlots;
        private final int usedSlots;
        private final boolean dynamicSlot;
        private final List<Long> runningJobIds;

        private WorkerEntry(
                String address,
                int totalSlots,
                int freeSlots,
                int usedSlots,
                boolean dynamicSlot,
                List<Long> runningJobIds) {
            this.address = address;
            this.totalSlots = totalSlots;
            this.freeSlots = freeSlots;
            this.usedSlots = usedSlots;
            this.dynamicSlot = dynamicSlot;
            this.runningJobIds = runningJobIds;
        }
    }
}
