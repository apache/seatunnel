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
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * End-to-end guard for the lifecycle of dynamically created slots across a master failover.
 *
 * <p><b>The contract.</b> With {@code dynamic-slot: true} (the engine default), a worker creates a
 * fresh slot for every task group a job asks for and records the job as the slot owner. While a job
 * runs, its slots are persisted in {@code engine_ownedSlotProfilesIMap} together with the task
 * group they serve. When the active master dies, the promoted master must <em>adopt</em> exactly
 * those still-active slots for the restored job instead of asking the worker for new ones: the
 * worker keeps running the pre-failover task groups, so a fresh allocation would leave the old
 * slots assigned to nobody while the job's new ownership record points at different slots. This
 * test pins the whole path: two master nodes and one worker start a streaming job with two task
 * groups on a worker whose fixed slot count is one; after a periodic checkpoint the active master
 * is killed; the promoted master must restore the job to RUNNING and keep checkpointing using the
 * same two dynamic slot ids, with exactly one ownership record per task group. Cancelling the
 * restored job must then return every dynamic slot (the worker's assigned set becomes empty,
 * released dynamic slots do not become fixed slots, no ownership record remains, and the job master
 * is released).
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Dynamic slots are discarded rather
 * than returned to a fixed pool, so {@code assignedSlots} on the worker is the only record of which
 * slots are still in use. The failover restore path has two competing ways to obtain a slot: reuse
 * the persisted, still-active slot ({@code JobMaster#getReusableSlot}) or request a new one from
 * the resource manager. If reuse stops working for dynamic slots, the job keeps running on its
 * adopted tasks and every contract at the job level still passes - RUNNING status, checkpoints,
 * data - but the worker accumulates assigned slots that the new master no longer references. On a
 * long-lived cluster that drift grows with every master switch, corrupts the advertised resource
 * view and eventually makes capacity-based scheduling wrong. The fixed-slot reuse test (#11458)
 * asserts only that the restored job owns the same <em>number</em> of fixed slots; the existing
 * split-cluster failover tests run with dynamic slots but never inspect which slots the restored
 * job actually owns. No existing test compares the dynamic slot identity across a master failover.
 *
 * <p><b>Determinism.</b> The cluster runs inside the test JVM, so the test reads the worker's slot
 * service directly. The streaming fixture reads one bounded split and then stays idle, which keeps
 * the job RUNNING with both task groups (and therefore both slots) deployed until the test cancels
 * it. Slot observations are waits on the worker profile, and the post-failover assertion runs only
 * after a checkpoint completed on the new master, so it cannot race the restore: a new checkpoint
 * means the restored tasks acknowledged a barrier through the slots under test.
 */
@Slf4j
public class DynamicSlotMasterFailoverIT {

    private static final String CONF_FILE =
            "dynamic-slot-failover/stream_fake_to_console_dynamic_slot.conf";

    private static final String JOB_NAME = "DynamicSlotMasterFailoverIT";

    /** Deliberately one, so the two task groups cannot be served by a fixed pool. */
    private static final int SLOT_NUM = 1;

    /** One split enumerator plus one chained reader/writer task group. */
    private static final int EXPECTED_TASK_GROUP_SLOTS = 2;

    private static final long STATE_TIMEOUT_SECONDS = 120L;

    private static final long SLOT_TIMEOUT_SECONDS = 60L;

    /**
     * A lone hybrid member must remain discoverable without becoming an active coordinator.
     * Rejoining with a new UUID must restore the same job and advance its checkpoints.
     */
    @Test
    public void testHybridMemberMinimumAcrossWorkerLoss() throws Exception {
        String name = "HybridMemberMinimum_" + System.nanoTime();
        int port = TestUtils.getAvailablePort(2);
        HazelcastInstanceImpl first = startProtectedMember(name, port, port);
        HazelcastInstanceImpl peer = null;
        SeaTunnelClient client = null;
        try {
            SeaTunnelServer server = getServer(first);
            // Check the actual Hazelcast policy. Parsing backup-count alone does not configure
            // IMap.
            Assertions.assertEquals(
                    2,
                    first.getConfig()
                            .findMapConfig(Constant.IMAP_RUNNING_JOB_INFO)
                            .getBackupCount());
            Assertions.assertEquals(
                    2,
                    first.getConfig()
                            .findMapConfig(Constant.IMAP_RUNNING_JOB_STATE)
                            .getBackupCount());
            Assertions.assertTrue(server.isBelowMemberMinimum());
            Assertions.assertFalse(server.isCoordinatorActive());
            peer = startProtectedMember(name, port + 1, port);
            awaitClusterSize(first, 2);
            awaitCoordinatorActive(first, 60);
            awaitWorkerRegistered(first);
            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig cc = ConfigProvider.locateAndGetClientConfig();
            cc.setClusterName(TestUtils.getClusterName(name));
            cc.getNetworkConfig()
                    .setAddresses(Arrays.asList("127.0.0.1:" + port, "127.0.0.1:" + (port + 1)));
            client = new SeaTunnelClient(cc);
            JobConfig job = new JobConfig();
            job.setName(name);
            ClientJobProxy proxy =
                    client.createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), job, newSeaTunnelConfig(name))
                            .execute();
            long jobId = proxy.getJobId();
            long previous = awaitCheckpointAtLeast(first, jobId, 2L);

            peer.getLifecycleService().terminate();
            peer = null;
            awaitClusterSize(first, 1);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> server.isBelowMemberMinimum() && !server.isCoordinatorActive());
            Assertions.assertThrows(SeaTunnelEngineException.class, server::getCoordinatorService);

            // A new client connects during suspension. Its submission must remain pending
            // until the same cluster can safely execute jobs again.
            ExecutorService submitter = Executors.newSingleThreadExecutor();
            try (SeaTunnelClient fresh = new SeaTunnelClient(cc)) {
                JobConfig second = new JobConfig();
                second.setName(name + "_second");
                Future<ClientJobProxy> pending =
                        submitter.submit(
                                () ->
                                        fresh.createExecutionContext(
                                                        TestUtils.getResource(CONF_FILE),
                                                        second,
                                                        newSeaTunnelConfig(name))
                                                .execute());
                Assertions.assertThrows(
                        TimeoutException.class, () -> pending.get(2, TimeUnit.SECONDS));
                peer = startProtectedMember(name, port + 1, port);
                awaitClusterSize(first, 2);
                awaitCoordinatorActive(first, 60);
                ClientJobProxy submitted = pending.get(60, TimeUnit.SECONDS);
                Assertions.assertNotEquals(jobId, submitted.getJobId());
                awaitJobStatus(submitted, JobStatus.RUNNING);
                awaitJobStatus(proxy, JobStatus.RUNNING);
                awaitCheckpointAbove(first, jobId, previous);
                submitted.cancelJob();
                awaitJobStatus(submitted, JobStatus.CANCELED);
            } finally {
                submitter.shutdownNow();
            }
            proxy.cancelJob();
            awaitJobStatus(proxy, JobStatus.CANCELED);
        } finally {
            try {
                if (client != null) {
                    client.close();
                }
            } finally {
                if (peer != null) {
                    peer.getLifecycleService().terminate();
                }
                first.getLifecycleService().terminate();
            }
        }
    }

    private static HazelcastInstanceImpl startProtectedMember(String name, int port, int seed) {
        SeaTunnelConfig config = newSeaTunnelConfig(name);
        config.getEngineConfig().setMinActiveMembers(2);
        config.getEngineConfig().setBackupCount(2);
        config.getHazelcastConfig()
                .getNetworkConfig()
                .setPort(port)
                .setPortAutoIncrement(false)
                .getJoin()
                .getTcpIpConfig()
                .setMembers(Arrays.asList("127.0.0.1:" + seed, "127.0.0.1:" + (seed + 1)));
        config.getHazelcastConfig()
                .getNetworkConfig()
                .getInterfaces()
                .setEnabled(true)
                .addInterface("127.0.0.1");
        config.getHazelcastConfig().setProperty("hazelcast.wait.seconds.before.join", "1");
        config.getHazelcastConfig().setProperty("hazelcast.operation.generic.thread.count", "6");
        return SeaTunnelServerStarter.createMasterAndWorkerHazelcastInstance(config);
    }

    @Test
    public void testDynamicSlotsAreReusedAcrossMasterFailover() throws Exception {
        String testClusterName = "DynamicSlotMasterFailoverIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        try {
            masterNode1 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            newSeaTunnelConfig(testClusterName));
            masterNode2 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            newSeaTunnelConfig(testClusterName));
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            newSeaTunnelConfig(testClusterName));

            awaitClusterSize(masterNode1, 3);
            HazelcastInstanceImpl activeMaster = awaitActiveMaster(masterNode1, masterNode2);
            HazelcastInstanceImpl standbyMaster =
                    activeMaster == masterNode1 ? masterNode2 : masterNode1;
            SeaTunnelServer workerServer = getServer(workerNode);
            awaitWorkerRegistered(activeMaster);

            Common.setDeployMode(DeployMode.CLIENT);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(JOB_NAME);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobProxy jobProxy =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE),
                                    jobConfig,
                                    newSeaTunnelConfig(testClusterName))
                            .execute();
            long jobId = jobProxy.getJobId();
            log.warn("Submitted job {} for dynamic-slot master-failover guard", jobId);

            awaitJobStatus(jobProxy, JobStatus.RUNNING);
            // Two completed checkpoints make the pre-failover state unambiguous: the coordinator
            // has stored a checkpoint, and the slots are already serving acknowledged barriers.
            long checkpointBeforeFailover = awaitCheckpointAtLeast(activeMaster, jobId, 2L);

            Set<Integer> slotsBeforeFailover =
                    awaitAssignedDynamicSlots(workerServer, jobId, EXPECTED_TASK_GROUP_SLOTS);
            assertNoFixedSlots(workerServer);
            assertOwnedSlots(workerNode, workerServer, jobId, slotsBeforeFailover);
            log.warn("Job {} owns dynamic slots {} before failover", jobId, slotsBeforeFailover);

            // Kill the active master while the worker keeps the job's tasks and slots running.
            activeMaster.shutdown();
            awaitCoordinatorActive(standbyMaster, 60);

            awaitJobStatus(jobProxy, JobStatus.RUNNING);
            long checkpointAfterFailover =
                    awaitCheckpointAbove(standbyMaster, jobId, checkpointBeforeFailover);
            log.warn(
                    "Job {} completed checkpoint {} after failover",
                    jobId,
                    checkpointAfterFailover);

            // The contract under test: adoption, not re-allocation. A fresh dynamic slot has a new
            // id, so comparing the exact id set catches both a duplicate assignment and a silent
            // re-allocation that happens to keep the count at two.
            Set<Integer> slotsAfterFailover = assignedDynamicSlots(workerServer);
            Assertions.assertEquals(
                    slotsBeforeFailover,
                    slotsAfterFailover,
                    "the promoted master must reuse the still-active dynamic slots instead of"
                            + " requesting new ones; before: "
                            + slotsBeforeFailover
                            + ", after: "
                            + slotsAfterFailover);
            assertNoFixedSlots(workerServer);
            assertOwnedSlots(workerNode, workerServer, jobId, slotsBeforeFailover);

            // A second checkpoint after the observation makes sure the adopted tasks keep running
            // through the slots, rather than the identity matching only in the restore window.
            awaitCheckpointAbove(standbyMaster, jobId, checkpointAfterFailover);

            jobProxy.cancelJob();
            awaitJobStatus(jobProxy, JobStatus.CANCELED);
            awaitNoAssignedSlots(workerServer);
            awaitNoOwnershipRecord(workerNode, jobId);
            awaitJobMasterReleased(standbyMaster, jobId);
            assertNoFixedSlots(workerServer);
        } finally {
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } finally {
                if (workerNode != null) {
                    workerNode.shutdown();
                }
                if (masterNode2 != null) {
                    masterNode2.shutdown();
                }
                if (masterNode1 != null) {
                    masterNode1.shutdown();
                }
            }
        }
    }

    /**
     * Builds a node config that makes the dynamic-slot contract explicit instead of relying on the
     * module default: dynamic slots on and a fixed slot count far below the task-group count. In
     * dynamic mode the engine forces REJECT scheduling, so the job is submitted only after the
     * worker registered its capacity.
     */
    private static SeaTunnelConfig newSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(true);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        return config;
    }

    private static SeaTunnelServer getServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedSize) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSize,
                                        node.getCluster().getMembers().size(),
                                        "the split cluster must have every member joined"));
    }

    private static HazelcastInstanceImpl awaitActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        final HazelcastInstanceImpl[] activeMasterRef = new HazelcastInstanceImpl[1];
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            activeMasterRef[0] =
                                    isCoordinatorActive(masterNode1)
                                            ? masterNode1
                                            : isCoordinatorActive(masterNode2) ? masterNode2 : null;
                            Assertions.assertNotNull(
                                    activeMasterRef[0],
                                    "one master must own the active coordinator");
                        });
        return activeMasterRef[0];
    }

    private static void awaitCoordinatorActive(
            HazelcastInstanceImpl masterNode, long timeoutSeconds) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(masterNode.getLifecycleService().isRunning());
                            Assertions.assertTrue(
                                    isCoordinatorActive(masterNode),
                                    "the standby master must become active after failover");
                        });
    }

    private static boolean isCoordinatorActive(HazelcastInstanceImpl node) {
        if (node == null || !node.getLifecycleService().isRunning()) {
            return false;
        }
        try {
            return getServer(node).getCoordinatorService().isCoordinatorActive();
        } catch (SeaTunnelEngineException e) {
            return false;
        }
    }

    private static void awaitWorkerRegistered(HazelcastInstanceImpl masterNode) {
        SeaTunnelServer server = getServer(masterNode);
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        server.getCoordinatorService()
                                                .getResourceManager()
                                                .getRegisterWorker()
                                                .isEmpty(),
                                        "the worker must register with the active master before"
                                                + " the job is submitted"));
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobProxy.getJobStatus(),
                                        "unexpected job status for job " + jobProxy.getJobId()));
    }

    private static long awaitCheckpointAtLeast(
            HazelcastInstanceImpl masterNode, long jobId, long minimumCheckpointId) {
        long[] observed = new long[1];
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            observed[0] = latestCompletedCheckpointId(masterNode, jobId);
                            Assertions.assertTrue(
                                    observed[0] >= minimumCheckpointId,
                                    "job "
                                            + jobId
                                            + " must complete checkpoint "
                                            + minimumCheckpointId
                                            + ", latest is "
                                            + observed[0]);
                        });
        return observed[0];
    }

    private static long awaitCheckpointAbove(
            HazelcastInstanceImpl masterNode, long jobId, long checkpointId) {
        long[] observed = new long[1];
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            observed[0] = latestCompletedCheckpointId(masterNode, jobId);
                            Assertions.assertTrue(
                                    observed[0] > checkpointId,
                                    "job "
                                            + jobId
                                            + " must complete a checkpoint after "
                                            + checkpointId
                                            + ", latest is "
                                            + observed[0]);
                        });
        return observed[0];
    }

    private static long latestCompletedCheckpointId(HazelcastInstanceImpl masterNode, long jobId) {
        PipelineCheckpointOverview overview = getPipelineCheckpointOverview(masterNode, jobId);
        if (overview == null
                || overview.getLatestCompleted() == null
                || overview.getCounts() == null) {
            return -1L;
        }
        return overview.getLatestCompleted().getCheckpointId();
    }

    private static PipelineCheckpointOverview getPipelineCheckpointOverview(
            HazelcastInstanceImpl masterNode, long jobId) {
        CheckpointOverview overview =
                getServer(masterNode)
                        .getEngineContext()
                        .getStateStores()
                        .auxiliary()
                        .checkpointOverviewStateStore()
                        .get(jobId);
        return overview == null ? null : overview.getPipelines().get(1);
    }

    /**
     * Waits until the worker reports exactly {@code expected} assigned dynamic slots, all owned by
     * the job, and returns their ids. Reading through the waits keeps the observation off a raw
     * sleep and lets a slow deploy finish first.
     */
    private static Set<Integer> awaitAssignedDynamicSlots(
            SeaTunnelServer workerServer, long jobId, int expected) {
        Awaitility.await()
                .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<Integer> slotIds = assignedDynamicSlots(workerServer);
                            Assertions.assertEquals(
                                    expected,
                                    slotIds.size(),
                                    "the job must own "
                                            + expected
                                            + " dynamic slots, currently "
                                            + slotIds);
                            assertSlotsOwnedBy(workerServer, jobId, slotIds);
                        });
        return assignedDynamicSlots(workerServer);
    }

    private static Set<Integer> assignedDynamicSlots(SeaTunnelServer workerServer) {
        SlotProfile[] assignedSlots =
                workerServer.getSlotService().getWorkerProfile().getAssignedSlots();
        if (assignedSlots == null) {
            return new TreeSet<>();
        }
        return Arrays.stream(assignedSlots)
                .map(SlotProfile::getSlotID)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static void assertSlotsOwnedBy(
            SeaTunnelServer workerServer, long jobId, Set<Integer> expectedSlotIds) {
        SlotProfile[] assignedSlots =
                workerServer.getSlotService().getWorkerProfile().getAssignedSlots();
        Assertions.assertNotNull(assignedSlots, "the worker must report its assigned slots");
        Assertions.assertEquals(
                expectedSlotIds.size(),
                assignedSlots.length,
                "the worker must report exactly the job's dynamic slots, got "
                        + Arrays.toString(assignedSlots));
        Set<Integer> seen = new TreeSet<>();
        for (SlotProfile slot : assignedSlots) {
            Assertions.assertEquals(
                    jobId,
                    slot.getOwnerJobID(),
                    "a dynamic slot must be owned by the running job, got " + slot);
            Assertions.assertTrue(
                    seen.add(slot.getSlotID()),
                    "the worker handed out the same dynamic slot twice: " + slot);
        }
        Assertions.assertEquals(expectedSlotIds, seen);
    }

    /**
     * Asserts the job's slot ownership record persisted for the restore points at exactly the
     * observed slot ids, one per task group.
     */
    private static void assertOwnedSlots(
            HazelcastInstanceImpl node,
            SeaTunnelServer workerServer,
            long jobId,
            Set<Integer> expectedSlotIds) {
        assertSlotsOwnedBy(workerServer, jobId, expectedSlotIds);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfiles =
                node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        Map<TaskGroupLocation, SlotProfile> jobSlots =
                ownedSlotProfiles.entrySet().stream()
                        .filter(entry -> entry.getKey().getJobId() == jobId)
                        .flatMap(entry -> entry.getValue().entrySet().stream())
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Assertions.assertEquals(
                EXPECTED_TASK_GROUP_SLOTS,
                jobSlots.size(),
                "the job must record exactly one owned slot per task group, got " + jobSlots);
        Set<Integer> ownedSlotIds =
                jobSlots.values().stream()
                        .map(SlotProfile::getSlotID)
                        .collect(Collectors.toCollection(TreeSet::new));
        Assertions.assertEquals(
                expectedSlotIds,
                ownedSlotIds,
                "the persisted ownership record must point at the adopted dynamic slots");
    }

    private static void assertNoFixedSlots(SeaTunnelServer workerServer) {
        SlotProfile[] unassignedSlots =
                workerServer.getSlotService().getWorkerProfile().getUnassignedSlots();
        Assertions.assertTrue(
                unassignedSlots == null || unassignedSlots.length == 0,
                "dynamic-slot mode must not keep or recycle a fixed slot pool, but the worker"
                        + " reports "
                        + Arrays.toString(unassignedSlots));
    }

    private static void awaitNoAssignedSlots(SeaTunnelServer workerServer) {
        Awaitility.await()
                .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<Integer> assigned = assignedDynamicSlots(workerServer);
                            Assertions.assertTrue(
                                    assigned.isEmpty(),
                                    "cancelling the restored job must release every dynamic slot,"
                                            + " left "
                                            + assigned);
                        });
    }

    private static void awaitNoOwnershipRecord(HazelcastInstanceImpl node, long jobId) {
        IMap<PipelineLocation, Map<?, SlotProfile>> ownedSlotProfiles =
                node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        Awaitility.await()
                .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<Long> ownedJobIds =
                                    ownedSlotProfiles.keySet().stream()
                                            .map(PipelineLocation::getJobId)
                                            .collect(Collectors.toCollection(TreeSet::new));
                            Assertions.assertFalse(
                                    ownedJobIds.contains(jobId),
                                    "a cancelled job must not keep a slot ownership record, owned"
                                            + " job ids: "
                                            + ownedJobIds);
                        });
    }

    private static void awaitJobMasterReleased(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            SeaTunnelServer server = getServer(masterNode);
                            JobMaster jobMaster =
                                    server.getCoordinatorService().getJobMaster(jobId);
                            Assertions.assertNull(
                                    jobMaster, "a cancelled job must release its job master");
                        });
    }
}
