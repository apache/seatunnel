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
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * End-to-end guard for the dynamic-slot ownership of a job whose only worker is lost and replaced.
 *
 * <p><b>The contract.</b> In {@code dynamic-slot: true} mode a worker creates one slot per task
 * group instead of slicing a fixed pool, so the slot's worker address is the only identity of the
 * resource a task group holds. When the worker hosting every task group of a streaming job is shut
 * down, the job must survive the loss: it waits for capacity, restores on a replacement worker, and
 * re-acquires one fresh dynamic slot per task group on that worker. The distributed ownership map
 * must contain exactly one record per task group and every record must point at the replacement
 * worker; no record may keep pointing at the dead worker, no dynamic slot may be handed out twice
 * within the restored attempt, and cancelling the restored job must return every dynamic slot and
 * remove every ownership record, leaving the replacement worker's fixed pool and the resource
 * manager's capacity view empty again.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Dynamic slots are discarded rather
 * than returned to a fixed pool, so {@code assignedSlots} on the worker and the ownership map are
 * the only records of what is in use. Member removal is handled by a different code path from job
 * cancellation and from master failover: the task groups fail, the pipeline restores, and the
 * resource request is re-issued while the old worker's records may still be present. A regression
 * in that path either keeps the dead worker's records (so the next restore or the next job sees a
 * slot that cannot be reached) or re-uses a slot identity that is still assigned (so two task
 * groups share one slot context). Neither shows up in the existing dynamic-slot test, which keeps
 * one node alive for the whole job, nor in the fixed-slot failover tests, which never inspect
 * dynamic slot identity or ownership.
 *
 * <p><b>Determinism.</b> The cluster and the client run inside the test JVM. The job is submitted
 * while the first worker is the only worker, so every task group is provably placed on it. The
 * replacement worker is started and observed as registered before the first worker is shut down, so
 * the restore has capacity immediately; all slot observations are reads of the worker profile and
 * of the distributed ownership map, not sleeps. The source is a long-running streaming FakeSource,
 * so the job cannot finish while the assertions run.
 */
@Slf4j
public class DynamicSlotWorkerReplacementIT {

    private static final String CONF_FILE =
            "dynamic-slot-replacement/stream_fake_to_console_slot_owner.conf";

    /** One split enumerator plus one fused reader/writer task group. */
    private static final int EXPECTED_TASK_GROUP_SLOTS = 2;

    /** Deliberately below the task-group count: dynamic mode must not be bounded by it. */
    private static final int SLOT_NUM = 1;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60;

    private static final long JOB_TIMEOUT_SECONDS = 120;

    private static final long SLOT_TIMEOUT_SECONDS = 120;

    private static final long CANCEL_TIMEOUT_SECONDS = 60;

    @Test
    public void testDynamicSlotsFollowTheReplacementWorker() throws Exception {
        String testCaseName = "DynamicSlotWorkerReplacementIT";
        String testClusterName = TestUtils.getClusterName(testCaseName);

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl firstWorker = null;
        HazelcastInstanceImpl replacementWorker = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;

        SeaTunnelConfig masterConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig firstWorkerConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig replacementWorkerConfig = getSeaTunnelConfig(testClusterName);

        try {
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            firstWorker = SeaTunnelServerStarter.createWorkerHazelcastInstance(firstWorkerConfig);
            awaitClusterSize(masterNode, 2);
            awaitRegisteredWorkers(masterNode, 1);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(testClusterName);
            engineClient = new SeaTunnelClient(clientConfig);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            job =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), jobConfig, masterConfig)
                            .execute();
            long jobId = job.getJobId();

            awaitJobStatus(job, JobStatus.RUNNING);
            awaitAssignedSlots(firstWorker, jobId, EXPECTED_TASK_GROUP_SLOTS);
            Address firstWorkerAddress = addressOf(firstWorker);
            awaitSlotOwnership(masterNode, jobId, firstWorkerAddress);

            // The replacement worker is already part of the cluster before the loss, so the
            // restore that follows the shutdown has capacity immediately and does not depend on a
            // later registration event.
            replacementWorker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(replacementWorkerConfig);
            awaitClusterSize(masterNode, 3);
            awaitRegisteredWorkers(masterNode, 2);
            final HazelcastInstanceImpl finalReplacementWorker = replacementWorker;
            final HazelcastInstanceImpl finalMasterNode = masterNode;
            Assertions.assertEquals(
                    0,
                    assignedSlots(finalReplacementWorker, jobId).size(),
                    "the replacement worker must not receive slots while the first worker is"
                            + " healthy");

            // Lose the worker that hosts every task group of the job.
            firstWorker.shutdown();
            firstWorker = null;
            awaitClusterSize(masterNode, 2);

            // The job must restore in place on the replacement worker, not stay PENDING and not
            // keep an ownership record for the vanished member.
            awaitJobStatus(job, JobStatus.RUNNING);
            awaitAssignedSlots(finalReplacementWorker, jobId, EXPECTED_TASK_GROUP_SLOTS);
            Address replacementAddress = addressOf(finalReplacementWorker);
            awaitSlotOwnership(masterNode, jobId, replacementAddress);

            // Re-sampling the slot count and the ownership record over a stability window rejects
            // a restore that keeps acquiring slots or loses its ownership record. It does not pin
            // an immutable TaskGroupLocation -> (worker, slot, sequence) identity set; the unique
            // ids below only reject two task groups sharing one slot.
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .during(3, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        EXPECTED_TASK_GROUP_SLOTS,
                                        assignedSlots(finalReplacementWorker, jobId).size(),
                                        "the restored job must keep exactly one dynamic slot per"
                                                + " task group");
                                assertSlotOwnership(finalMasterNode, jobId, replacementAddress);
                            });

            cancelJobWithinDeadline(job);
            awaitJobStatus(job, JobStatus.CANCELED);

            Awaitility.await()
                    .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        assignedSlots(finalReplacementWorker, jobId).isEmpty(),
                                        "a cancelled job must release every dynamic slot it owned: "
                                                + assignedSlots(finalReplacementWorker, jobId));
                                WorkerProfile profile =
                                        serverOf(finalReplacementWorker)
                                                .getSlotService()
                                                .getWorkerProfile();
                                SlotProfile[] unassignedSlots = profile.getUnassignedSlots();
                                Assertions.assertTrue(
                                        unassignedSlots == null || unassignedSlots.length == 0,
                                        "released dynamic slots must not be recycled into a fixed"
                                                + " pool: "
                                                + Arrays.toString(unassignedSlots));
                                Assertions.assertTrue(
                                        ownedSlotProfiles(finalMasterNode, jobId).isEmpty(),
                                        "a cancelled job must leave no slot ownership record: "
                                                + ownedSlotProfiles(finalMasterNode, jobId));
                            });

            Awaitility.await()
                    .atMost(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNull(
                                            serverOf(finalMasterNode)
                                                    .getCoordinatorService()
                                                    .getJobMaster(jobId),
                                            "a cancelled job must release its job master"));
            job = null;
        } finally {
            // Every teardown step is bounded and isolated by its own try/catch: a stalled or
            // failing master RPC, a client close or a member shutdown must neither skip the
            // remaining resources nor outlive this test in the shared engine integration lane.
            if (job != null) {
                cancelJobBestEffort(job);
            }
            if (engineClient != null) {
                try {
                    engineClient.close();
                } catch (Throwable e) {
                    log.warn("Teardown failed to close the engine client", e);
                }
            }
            if (replacementWorker != null) {
                try {
                    replacementWorker.shutdown();
                } catch (Throwable e) {
                    log.warn("Teardown failed to shut down the replacement worker", e);
                }
            }
            if (firstWorker != null) {
                try {
                    firstWorker.shutdown();
                } catch (Throwable e) {
                    log.warn("Teardown failed to shut down the first worker", e);
                }
            }
            if (masterNode != null) {
                try {
                    masterNode.shutdown();
                } catch (Throwable e) {
                    log.warn("Teardown failed to shut down the master node", e);
                }
            }
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(testClusterName);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Explicit, so the test keeps pinning dynamic-slot behavior if the default ever changes.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(true);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        return seaTunnelConfig;
    }

    private static SeaTunnelServer serverOf(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static Address addressOf(HazelcastInstanceImpl node) {
        return node.getCluster().getLocalMember().getAddress();
    }

    /**
     * Waits until the ownership map has been rewritten for the restored attempt. The map is updated
     * by the resource pre-apply step, so a direct read right after the assigned-slot read could
     * still observe the previous worker's records.
     */
    private static void awaitSlotOwnership(
            HazelcastInstanceImpl masterNode, long jobId, Address expectedWorker) {
        Awaitility.await()
                .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertSlotOwnership(masterNode, jobId, expectedWorker));
    }

    /**
     * Asserts that the running job owns exactly one dynamic slot per task group, that every slot is
     * on {@code expectedWorker}, that no slot identity is handed out twice, and that the
     * distributed ownership map has exactly one record per task group pointing at that same worker.
     */
    private static void assertSlotOwnership(
            HazelcastInstanceImpl masterNode, long jobId, Address expectedWorker) {
        List<SlotProfile> owned = ownedSlotProfiles(masterNode, jobId);
        Assertions.assertEquals(
                EXPECTED_TASK_GROUP_SLOTS,
                owned.size(),
                "the job must record exactly one owned slot per task group: " + owned);

        Set<Integer> slotIds = new HashSet<>();
        for (SlotProfile slot : owned) {
            Assertions.assertEquals(
                    expectedWorker,
                    slot.getWorker(),
                    "every owned slot of the restored job must point at "
                            + expectedWorker
                            + ", but got "
                            + slot);
            Assertions.assertTrue(
                    slotIds.add(slot.getSlotID()),
                    "the engine handed out the same dynamic slot identity twice: " + owned);
        }

        IMap<PipelineLocation, Map<?, SlotProfile>> ownershipMap =
                masterNode.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        long records =
                ownershipMap.entrySet().stream()
                        .filter(entry -> entry.getKey().getJobId() == jobId)
                        .mapToLong(entry -> entry.getValue().size())
                        .sum();
        Assertions.assertEquals(
                (long) EXPECTED_TASK_GROUP_SLOTS,
                records,
                "a failed-over job must not keep extra ownership records for the dead worker: "
                        + owned);

        // The resource manager is the capacity authority. A slot that survives on the vanished
        // worker there would permanently reserve capacity, even if the job master's map is clean.
        List<SlotProfile> managerSlots =
                serverOf(masterNode).getCoordinatorService().getResourceManager()
                        .getAssignedSlots(Collections.emptyMap()).stream()
                        .filter(slot -> slot.getOwnerJobID() == jobId)
                        .collect(Collectors.toList());
        Assertions.assertEquals(
                EXPECTED_TASK_GROUP_SLOTS,
                managerSlots.size(),
                "the resource manager must account for exactly the job's dynamic slots: "
                        + managerSlots);
        Assertions.assertTrue(
                managerSlots.stream().allMatch(slot -> expectedWorker.equals(slot.getWorker())),
                "the resource manager must not keep capacity on the dead worker: " + managerSlots);
    }

    private static List<SlotProfile> ownedSlotProfiles(
            HazelcastInstanceImpl masterNode, long jobId) {
        IMap<PipelineLocation, Map<?, SlotProfile>> ownershipMap =
                masterNode.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        return ownershipMap.entrySet().stream()
                .filter(entry -> entry.getKey().getJobId() == jobId)
                .flatMap(entry -> entry.getValue().values().stream())
                .collect(Collectors.toList());
    }

    private static List<SlotProfile> assignedSlots(HazelcastInstanceImpl workerNode, long jobId) {
        WorkerProfile profile = serverOf(workerNode).getSlotService().getWorkerProfile();
        SlotProfile[] slots = profile.getAssignedSlots();
        if (slots == null) {
            return Collections.emptyList();
        }
        return Arrays.stream(slots)
                .filter(slot -> slot.getOwnerJobID() == jobId)
                .collect(Collectors.toList());
    }

    private static void awaitAssignedSlots(
            HazelcastInstanceImpl workerNode, long jobId, int expectedCount) {
        Awaitility.await()
                .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<SlotProfile> slots = assignedSlots(workerNode, jobId);
                            Assertions.assertEquals(
                                    expectedCount,
                                    slots.size(),
                                    "unexpected number of dynamic slots on the worker: " + slots);
                            Set<Integer> ids =
                                    slots.stream()
                                            .map(SlotProfile::getSlotID)
                                            .collect(Collectors.toCollection(TreeSet::new));
                            Assertions.assertEquals(
                                    expectedCount,
                                    ids.size(),
                                    "a dynamic slot identity was handed out twice: " + slots);
                        });
    }

    private static void awaitRegisteredWorkers(
            HazelcastInstanceImpl masterNode, int expectedCount) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedCount,
                                        serverOf(masterNode)
                                                .getCoordinatorService()
                                                .getResourceManager()
                                                .getRegisterWorker()
                                                .size(),
                                        "unexpected number of registered workers"));
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedSize) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSize,
                                        node.getCluster().getMembers().size(),
                                        "unexpected cluster size"));
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "unexpected status for job " + job.getJobId()));
    }

    /**
     * Cancels the job on a test-owned daemon thread and fails if the master-bound RPC does not
     * return within {@link #CANCEL_TIMEOUT_SECONDS}; a wedged master must not hang the suite before
     * teardown.
     */
    private static void cancelJobWithinDeadline(ClientJobProxy job) throws Exception {
        ExecutorService executor = newCancelExecutor("DynamicSlotWorkerReplacementIT-cancel");
        try {
            Future<Void> future =
                    executor.submit(
                            () -> {
                                job.cancelJob();
                                return null;
                            });
            try {
                future.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                future.cancel(true);
                throw new AssertionError(
                        "Timed out after "
                                + CANCEL_TIMEOUT_SECONDS
                                + "s cancelling job "
                                + job.getJobId(),
                        e);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                if (cause instanceof Exception) {
                    throw (Exception) cause;
                }
                throw new AssertionError("Cancelling the job failed", cause);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Best-effort cancellation used only by teardown. {@link ClientJobProxy#cancelJob()} joins the
     * master RPC future without a timeout of this test's, so repeating it after a bounded cancel
     * has already timed out could block teardown forever on the same stalled path and keep the
     * client and the members alive. The call therefore runs on its own daemon thread under the same
     * {@link #CANCEL_TIMEOUT_SECONDS} deadline, and both a timeout and a failure are logged and
     * swallowed: teardown must always continue to the remaining resources.
     */
    private static void cancelJobBestEffort(ClientJobProxy job) {
        ExecutorService executor =
                newCancelExecutor("DynamicSlotWorkerReplacementIT-cancel-teardown");
        try {
            Future<Void> future =
                    executor.submit(
                            () -> {
                                job.cancelJob();
                                return null;
                            });
            try {
                future.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                future.cancel(true);
                log.warn(
                        "Teardown cancellation of job {} did not return within {}s, continuing"
                                + " shutdown",
                        job.getJobId(),
                        CANCEL_TIMEOUT_SECONDS);
            } catch (InterruptedException e) {
                future.cancel(true);
                Thread.currentThread().interrupt();
                log.warn(
                        "Teardown cancellation of job {} was interrupted, continuing shutdown",
                        job.getJobId());
            } catch (ExecutionException e) {
                log.warn(
                        "Teardown cancellation of job {} failed, continuing shutdown",
                        job.getJobId(),
                        e.getCause() == null ? e : e.getCause());
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Creates a single-thread executor whose worker is a daemon thread, so it can never hold the
     * JVM (and therefore the test lane) open.
     */
    private static ExecutorService newCancelExecutor(String threadName) {
        return Executors.newSingleThreadExecutor(
                runnable -> {
                    Thread thread = new Thread(runnable, threadName);
                    thread.setDaemon(true);
                    return thread;
                });
    }
}
