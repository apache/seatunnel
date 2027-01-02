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
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.WorkerExecutionMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.joiner.LiteNodeDropOutTcpIpJoiner;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * End-to-end guard for the startup order in which a Zeta worker (Hazelcast lite member) is launched
 * before any master exists.
 *
 * <p><b>The contract.</b> A separated cluster may be started worker-first: every worker process
 * comes up, finds no master, and keeps retrying the configured master addresses. When the first
 * master is launched afterwards it must be able to claim mastership over that waiting lite member,
 * the lite member must join as a non-master member, and the ResourceManager on the new master must
 * register it as a worker. That worker must then be a fully usable schedule target: a job submitted
 * to the cluster is placed on it, receives one fixed slot per task group, stays {@code RUNNING},
 * and releases every slot when it is cancelled while the cluster keeps both members.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> A lite member can never assume the
 * master role, so its join loop differs from a normal member's: when the only candidates are
 * unreachable or temporarily blacklisted it has to clear the temporary blacklist and keep retrying
 * instead of claiming mastership. That is the regression fixed by <a
 * href="https://github.com/apache/seatunnel/pull/12755">#12755</a>: before it, a worker that missed
 * its master once could never retry the address and either shut down after {@code
 * hazelcast.max.join.seconds} or stayed out of the cluster while the master ran alone. Neither
 * symptom is a connector or SQL problem: the master looks healthy, submissions succeed, and jobs
 * simply wait forever because no worker is ever registered. The failure appears only at process
 * startup, so it is invisible to every test that starts the master first.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code LiteNodeDropOutTcpIpJoinerTest} and
 * {@code LiteNodeDropOutDiscoveryJoinerTest} fabricate the joiner state in a unit test; they never
 * start a real master, form a real cluster, register a resource manager worker or schedule a job.
 * {@code WorkerTagClusterTest}, {@code TagFilterLateWorkerPlacementIT} and every split-cluster
 * failover IT create the master first and only then the worker, so the worker-first join loop is
 * never exercised end to end.
 *
 * <p><b>Determinism.</b> The worker is started on a dedicated daemon thread with a fixed port and
 * is configured with the fixed address its master will later occupy, exactly like a separated
 * deployment. The test waits until the worker port accepts connections and until the master address
 * is still unbound, then waits for the joiner's own retry-state log line, which it emits only after
 * the configured master address was tried, failed and temporarily blacklisted. That observation,
 * not a sleep, gates the master launch, so a descheduled worker cannot let the first real
 * connection succeed and hide a broken retry. Every later observation is an Awaitility poll of real
 * cluster membership, the real ResourceManager registry and the real worker slot profile.
 */
@Slf4j
public class WorkerStartupBeforeMasterIT {

    private static final String CONF_FILE =
            "worker-before-master/stream_fake_to_console_worker_bootstrap.conf";

    /** One split enumerator plus one fused reader/writer task group. */
    private static final int EXPECTED_TASK_GROUP_SLOTS = 2;

    private static final int SLOT_NUM = 5;

    private static final long CLUSTER_TIMEOUT_SECONDS = 120;

    private static final long JOB_TIMEOUT_SECONDS = 120;

    private static final long SLOT_TIMEOUT_SECONDS = 60;

    private static final long CANCEL_TIMEOUT_SECONDS = 60;

    /**
     * The joiner logs this once, at INFO, on the first retry pass in which the configured master
     * address has been tried, failed and temporarily blacklisted. It is the test-owned proof that
     * the worker exercised the failed candidate before the master is published; a bound socket plus
     * a sleep only proves the socket was bound.
     */
    private static final String JOIN_RETRY_STATE_FRAGMENT =
            "temporarily blacklisted. It will keep retrying";

    /** Bound for the worker to reach that retry state before the master is allowed to start. */
    private static final long WORKER_JOIN_OBSERVATION_TIMEOUT_SECONDS = 120;

    @Test
    public void testCombinedMemberEmitsWorkerRegistrationSignalAndRegistersWorker() {
        String testClusterName =
                TestUtils.getClusterName("WorkerStartupBeforeMasterIT-combined-member");
        int memberPort = TestUtils.getAvailablePort(1);
        String memberAddressString = "localhost:" + memberPort;

        HazelcastInstanceImpl combinedNode = null;
        try (WorkerRegistrationCapture registrationCapture = WorkerRegistrationCapture.install()) {
            SeaTunnelConfig combinedConfig =
                    getSeaTunnelConfig(testClusterName, memberPort, memberAddressString);
            Assertions.assertEquals(
                    WorkerExecutionMode.STANDALONE,
                    combinedConfig.getEngineConfig().getWorkerResourceManager(),
                    "default combined member must stay in thread mode");

            combinedNode = SeaTunnelServerStarter.createHazelcastInstance(combinedConfig);
            awaitClusterSize(combinedNode, 1);

            Member localMember = combinedNode.getCluster().getLocalMember();
            Assertions.assertFalse(
                    localMember.isLiteMember(), "combined member must not start as a lite member");
            Address localAddress = localMember.getAddress();
            awaitRegisteredWorker(combinedNode, localAddress);

            String expectedMessage = "received new worker register: " + localAddress;
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            registrationCapture.countMatching(expectedMessage),
                                            "combined member must emit the address-specific worker"
                                                    + " registration log once, captured="
                                                    + registrationCapture.lines()));
        } finally {
            if (combinedNode != null) {
                combinedNode.shutdown();
            }
        }
    }

    @Test
    public void testWorkerStartedBeforeMasterJoinsAndRunsAJob() throws Exception {
        String testCaseName = "WorkerStartupBeforeMasterIT";
        String testClusterName = TestUtils.getClusterName(testCaseName);
        // A private range, so the worker can be pinned to a known port and observed listening
        // before any master exists, and the master can be pinned to the address the worker was
        // configured to join.
        int workerPort = TestUtils.getAvailablePort(2);
        int masterPort = workerPort + 1;
        String masterAddressString = "localhost:" + masterPort;

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        ExecutorService workerStarter = null;
        JoinRetryCapture joinRetryCapture = null;

        try {
            // A real separated deployment: the worker knows the configured master address before
            // that master exists, and both members keep a fixed port. The worker can therefore only
            // become a member by retrying the configured master address.
            SeaTunnelConfig workerConfig =
                    getSeaTunnelConfig(testClusterName, workerPort, masterAddressString);
            SeaTunnelConfig masterConfig =
                    getSeaTunnelConfig(testClusterName, masterPort, masterAddressString);

            // Hazelcast blocks the creating thread until the member either joins or exhausts the
            // join deadline, and a lite member cannot finish joining before a master exists. Start
            // it on its own thread, wait until it is listening, and only then start the master.
            workerStarter =
                    Executors.newSingleThreadExecutor(
                            runnable -> {
                                Thread thread =
                                        new Thread(runnable, testCaseName + "-worker-starter");
                                thread.setDaemon(true);
                                return thread;
                            });
            // Installed before the worker starts: the engine routes Hazelcast's ILogger to Log4j2,
            // and the worker shares this JVM's Log4j2 context.
            joinRetryCapture = JoinRetryCapture.install();
            Future<HazelcastInstanceImpl> workerFuture =
                    workerStarter.submit(
                            () ->
                                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                                            workerConfig));
            awaitListening(workerPort);
            Assertions.assertFalse(
                    isListening(masterPort),
                    "the master address must be unbound while the worker starts first");
            JoinRetryCapture finalJoinRetryCapture = joinRetryCapture;
            Awaitility.await()
                    .atMost(WORKER_JOIN_OBSERVATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            finalJoinRetryCapture.sawJoinRetryState(),
                                            "the worker must have tried the configured master"
                                                    + " address, failed and temporarily"
                                                    + " blacklisted it before the master starts;"
                                                    + " captured joiner lines: "
                                                    + finalJoinRetryCapture.lines()));

            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            workerNode = getWithinDeadline(workerFuture, CLUSTER_TIMEOUT_SECONDS);
            HazelcastInstanceImpl finalMasterNode = masterNode;
            HazelcastInstanceImpl finalWorkerNode = workerNode;

            awaitClusterSize(masterNode, 2);
            Address masterAddress = addressOf(masterNode);
            Address workerAddress = addressOf(workerNode);

            // The worker found no master when it started, so it must not have claimed mastership
            // itself: the cluster has exactly one non-lite member and it is the node started
            // second, while the pre-started worker is a lite member of that cluster.
            Assertions.assertEquals(
                    Collections.singleton(masterAddress),
                    nonLiteMemberAddresses(masterNode),
                    "the master started last must be the only non-lite member, so the worker that"
                            + " started first never claimed mastership");
            Assertions.assertTrue(
                    workerNode.getCluster().getLocalMember().isLiteMember(),
                    "a SeaTunnel worker must stay a Hazelcast lite member");
            Assertions.assertTrue(
                    masterNode.getCluster().getMembers().stream()
                            .anyMatch(member -> member.getAddress().equals(workerAddress)),
                    "the pre-started worker must be a member of the cluster formed by the master");

            // A Hazelcast member is not a schedule target by itself: the master's ResourceManager
            // must know the worker before any slot can be requested from it.
            awaitRegisteredWorker(masterNode, workerAddress);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(testClusterName);
            clientConfig
                    .getNetworkConfig()
                    .setAddresses(Collections.singletonList(addressString(masterAddress)));
            engineClient = new SeaTunnelClient(clientConfig);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            job =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), jobConfig, masterConfig)
                            .execute();
            final ClientJobProxy submittedJob = job;
            long jobId = submittedJob.getJobId();

            awaitJobStatus(submittedJob, JobStatus.RUNNING);
            awaitAssignedSlots(workerNode, jobId, EXPECTED_TASK_GROUP_SLOTS);

            // Every allocated slot must belong to the worker that was started before the master,
            // and the resource manager must agree: the master node is not a schedule target.
            Awaitility.await()
                    .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                List<SlotProfile> managerSlots =
                                        serverOf(finalMasterNode).getCoordinatorService()
                                                .getResourceManager()
                                                .getAssignedSlots(Collections.emptyMap()).stream()
                                                .filter(slot -> slot.getOwnerJobID() == jobId)
                                                .collect(Collectors.toList());
                                Assertions.assertEquals(
                                        EXPECTED_TASK_GROUP_SLOTS,
                                        managerSlots.size(),
                                        "the resource manager must account for exactly the job's"
                                                + " slots: "
                                                + managerSlots);
                                Assertions.assertTrue(
                                        managerSlots.stream()
                                                .allMatch(
                                                        slot ->
                                                                workerAddress.equals(
                                                                        slot.getWorker())),
                                        "a job submitted to a master that joined a pre-started"
                                                + " worker must be placed on that worker: "
                                                + managerSlots);
                                Assertions.assertEquals(
                                        EXPECTED_TASK_GROUP_SLOTS,
                                        assignedSlots(finalWorkerNode, jobId).size(),
                                        "the pre-started worker must own one fixed slot per task"
                                                + " group of the job");
                            });

            // A worker that joined through the retry loop must stay stable after the job has been
            // scheduled on it: no dropout, no re-join and no slot churn while the job runs.
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .during(3, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        submittedJob.getJobStatus(),
                                        "the job must keep running on the pre-started worker");
                                Assertions.assertEquals(
                                        EXPECTED_TASK_GROUP_SLOTS,
                                        assignedSlots(finalWorkerNode, jobId).size(),
                                        "the job must keep one fixed slot per task group");
                                Assertions.assertEquals(
                                        Collections.singleton(masterAddress),
                                        nonLiteMemberAddresses(finalMasterNode),
                                        "the worker that started before the master must not"
                                                + " become a master candidate");
                            });

            cancelJobWithinDeadline(submittedJob);
            awaitJobStatus(submittedJob, JobStatus.CANCELED);
            job = null;

            Awaitility.await()
                    .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            assignedSlots(finalWorkerNode, jobId).isEmpty(),
                                            "a cancelled job must release every slot it held on the"
                                                    + " worker that joined before the master: "
                                                    + assignedSlots(finalWorkerNode, jobId)));

            // Cancelling the only job must not evict the pre-started worker from the cluster.
            Assertions.assertEquals(
                    2,
                    finalMasterNode.getCluster().getMembers().size(),
                    "the cluster must keep the pre-started worker after the job is cancelled");
            awaitRegisteredWorker(finalMasterNode, workerAddress);
        } finally {
            // Each step owns its failure: a wedged client call or a shutdown error must not skip
            // the remaining cleanup, and the job cancellation itself is bounded by the test
            // deadline because the master RPC it joins has no deadline of its own.
            if (job != null) {
                cancelJobBestEffort(job);
            }
            if (engineClient != null) {
                try {
                    engineClient.close();
                } catch (Throwable e) {
                    log.warn("Teardown of the engine client failed", e);
                }
            }
            if (workerNode != null) {
                try {
                    workerNode.shutdown();
                } catch (Throwable e) {
                    log.warn("Teardown of the worker node failed", e);
                }
            }
            if (masterNode != null) {
                try {
                    masterNode.shutdown();
                } catch (Throwable e) {
                    log.warn("Teardown of the master node failed", e);
                }
            }
            if (workerStarter != null) {
                workerStarter.shutdownNow();
            }
            if (joinRetryCapture != null) {
                joinRetryCapture.close();
            }
        }
    }

    /**
     * Cancels a leftover test job within {@link #CANCEL_TIMEOUT_SECONDS}. The finally path uses it
     * because {@code ClientJobProxy.cancelJob()} joins a master RPC future without a deadline, so a
     * stuck master would otherwise keep the test past its deadline and skip the resource cleanup
     * that follows.
     */
    private static void cancelJobBestEffort(ClientJobProxy job) {
        ExecutorService executor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(
                                            runnable,
                                            "WorkerStartupBeforeMasterIT-teardown-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<?> future = executor.submit(job::cancelJob);
            future.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Throwable e) {
            log.warn(
                    "Teardown cancellation of job {} did not complete within {}s",
                    job.getJobId(),
                    CANCEL_TIMEOUT_SECONDS,
                    e);
        } finally {
            executor.shutdownNow();
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(
            String testClusterName, int port, String masterAddress) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        Config hazelcastConfig = seaTunnelConfig.getHazelcastConfig();
        hazelcastConfig.setClusterName(testClusterName);
        hazelcastConfig.getNetworkConfig().setPort(port);
        hazelcastConfig.getNetworkConfig().setPortAutoIncrement(false);
        hazelcastConfig
                .getNetworkConfig()
                .getJoin()
                .getTcpIpConfig()
                .setMembers(Collections.singletonList(masterAddress));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        return seaTunnelConfig;
    }

    private static SeaTunnelServer serverOf(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static Address addressOf(HazelcastInstanceImpl node) {
        return node.getCluster().getLocalMember().getAddress();
    }

    private static String addressString(Address address) {
        return address.getHost() + ":" + address.getPort();
    }

    private static Set<Address> nonLiteMemberAddresses(HazelcastInstanceImpl node) {
        return node.getCluster().getMembers().stream()
                .filter(member -> !member.isLiteMember())
                .map(Member::getAddress)
                .collect(Collectors.toCollection(HashSet::new));
    }

    private static void awaitRegisteredWorker(
            HazelcastInstanceImpl masterNode, Address expectedWorkerAddress) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile worker =
                                    serverOf(masterNode)
                                            .getCoordinatorService()
                                            .getResourceManager()
                                            .getRegisterWorker()
                                            .get(expectedWorkerAddress);
                            Assertions.assertNotNull(
                                    worker,
                                    "the master must register the worker it joined as a schedule"
                                            + " target, registered="
                                            + serverOf(masterNode)
                                                    .getCoordinatorService()
                                                    .getResourceManager()
                                                    .getRegisterWorker()
                                                    .keySet());
                            Assertions.assertFalse(
                                    worker.isDynamicSlot(),
                                    "the worker must register with the fixed-slot mode configured"
                                            + " for this test");
                        });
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
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<SlotProfile> slots = assignedSlots(workerNode, jobId);
                            Assertions.assertEquals(
                                    expectedCount,
                                    slots.size(),
                                    "unexpected number of slots on the worker: " + slots);
                            Set<Integer> ids =
                                    slots.stream()
                                            .map(SlotProfile::getSlotID)
                                            .collect(Collectors.toCollection(HashSet::new));
                            Assertions.assertEquals(
                                    expectedCount,
                                    ids.size(),
                                    "the engine handed out the same slot identity twice: " + slots);
                        });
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
                                        "unexpected cluster size: "
                                                + node.getCluster().getMembers()));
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

    private static boolean isListening(int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 200);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Waits until the pre-started worker owns its member socket. The socket is bound before the
     * lite member enters the join retry loop, so a successful connect proves that the worker is up
     * and waiting for a master when the master is launched.
     */
    private static void awaitListening(int port) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            try (Socket socket = new Socket()) {
                                socket.connect(new InetSocketAddress("127.0.0.1", port), 200);
                                Assertions.assertTrue(
                                        socket.isConnected(),
                                        "worker port " + port + " is not accepting connections");
                            }
                        });
    }

    private static <T> T getWithinDeadline(Future<T> future, long timeoutSeconds) throws Exception {
        try {
            return future.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException e) {
            future.cancel(true);
            throw new AssertionError(
                    "The worker started before the master did not join within "
                            + timeoutSeconds
                            + "s",
                    e);
        } catch (java.util.concurrent.ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw new AssertionError("Starting the worker before the master failed", cause);
        }
    }

    /**
     * Cancels the job on a test-owned daemon thread and fails if the master-bound RPC does not
     * return within {@link #CANCEL_TIMEOUT_SECONDS}; a wedged master must not hang the suite before
     * teardown.
     */
    private static void cancelJobWithinDeadline(ClientJobProxy job) throws Exception {
        ExecutorService executor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, "WorkerStartupBeforeMasterIT-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<Void> future =
                    executor.submit(
                            () -> {
                                job.cancelJob();
                                return null;
                            });
            try {
                future.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (java.util.concurrent.TimeoutException e) {
                future.cancel(true);
                throw new AssertionError(
                        "Timed out after "
                                + CANCEL_TIMEOUT_SECONDS
                                + "s cancelling job "
                                + job.getJobId(),
                        e);
            } catch (java.util.concurrent.ExecutionException e) {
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
     * Captures the lite member joiner's own retry-state message. The engine routes Hazelcast's
     * {@code ILogger} to Log4j2, so the log line emitted by {@link
     * LiteNodeDropOutTcpIpJoiner#logRetryState} is observable in-process; a dedicated INFO-level
     * logger configuration is registered so the assertion does not depend on the level the
     * surrounding Log4j2 configuration gives that logger, and it stays additive so the regular
     * console output is unchanged.
     */
    private static final class JoinRetryCapture extends AbstractAppender implements AutoCloseable {

        private final LoggerContext loggerContext;
        private final List<String> lines = new CopyOnWriteArrayList<>();

        private JoinRetryCapture(LoggerContext loggerContext) {
            super(
                    "WorkerStartupBeforeMasterIT-join-retry-capture",
                    null,
                    PatternLayout.createDefaultLayout(),
                    false,
                    Property.EMPTY_ARRAY);
            this.loggerContext = loggerContext;
        }

        static JoinRetryCapture install() {
            LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
            JoinRetryCapture capture = new JoinRetryCapture(loggerContext);
            capture.start();
            String loggerName = LiteNodeDropOutTcpIpJoiner.class.getName();
            LoggerConfig loggerConfig = new LoggerConfig(loggerName, Level.INFO, true);
            loggerConfig.addAppender(capture, Level.INFO, null);
            Configuration configuration = loggerContext.getConfiguration();
            configuration.addLogger(loggerName, loggerConfig);
            loggerContext.updateLoggers();
            return capture;
        }

        @Override
        public void append(LogEvent event) {
            lines.add(event.getMessage().getFormattedMessage());
        }

        /** Whether the joiner reported the temporary-blacklist retry state at least once. */
        boolean sawJoinRetryState() {
            return lines.stream().anyMatch(line -> line.contains(JOIN_RETRY_STATE_FRAGMENT));
        }

        List<String> lines() {
            return lines;
        }

        @Override
        public void close() {
            stop();
            String loggerName = LiteNodeDropOutTcpIpJoiner.class.getName();
            loggerContext.getConfiguration().removeLogger(loggerName);
            loggerContext.updateLoggers();
        }
    }

    /**
     * Captures INFO logs emitted by {@link AbstractResourceManager} so container startup log probes
     * ({@code received new worker register: <address>}) are verified directly in-process even when
     * the surrounding E2E Log4j2 configuration defaults to WARN.
     */
    private static final class WorkerRegistrationCapture extends AbstractAppender
            implements AutoCloseable {

        private final LoggerContext loggerContext;
        private final List<String> lines = new CopyOnWriteArrayList<>();

        private WorkerRegistrationCapture(LoggerContext loggerContext) {
            super(
                    "WorkerStartupBeforeMasterIT-worker-register-capture",
                    null,
                    PatternLayout.createDefaultLayout(),
                    false,
                    Property.EMPTY_ARRAY);
            this.loggerContext = loggerContext;
        }

        static WorkerRegistrationCapture install() {
            LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
            WorkerRegistrationCapture capture = new WorkerRegistrationCapture(loggerContext);
            capture.start();
            String loggerName = AbstractResourceManager.class.getName();
            LoggerConfig loggerConfig = new LoggerConfig(loggerName, Level.INFO, true);
            loggerConfig.addAppender(capture, Level.INFO, null);
            Configuration configuration = loggerContext.getConfiguration();
            configuration.addLogger(loggerName, loggerConfig);
            loggerContext.updateLoggers();
            return capture;
        }

        @Override
        public void append(LogEvent event) {
            lines.add(event.getMessage().getFormattedMessage());
        }

        long countMatching(String exactMessage) {
            return lines.stream().filter(exactMessage::equals).count();
        }

        List<String> lines() {
            return lines;
        }

        @Override
        public void close() {
            stop();
            String loggerName = AbstractResourceManager.class.getName();
            loggerContext.getConfiguration().removeLogger(loggerName);
            loggerContext.updateLoggers();
        }
    }
}
