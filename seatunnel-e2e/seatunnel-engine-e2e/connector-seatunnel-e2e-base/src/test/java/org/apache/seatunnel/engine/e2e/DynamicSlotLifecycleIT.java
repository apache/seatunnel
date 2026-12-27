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
import org.apache.seatunnel.engine.e2e.dynamicslot.DynamicSlotHoldSink;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * End-to-end guard for the dynamic-slot lifecycle of Zeta jobs on a single worker.
 *
 * <p><b>The contract.</b> In {@code dynamic-slot: true} mode (the engine default) the worker does
 * not hand out slices of a pre-partitioned fixed pool: it creates a slot for every task group the
 * job asks for, regardless of {@code slot-num}, records the job as its owner, and gives every
 * created slot back when the job ends. This test pins that lifecycle on a worker configured with
 * {@code slot-num: 1} and a batch job whose parallelism is 3, i.e. three chained reader/writer task
 * groups plus the split enumerator: the job must run with four dynamically created slots (never
 * wait for or be rejected by the single fixed slot), own exactly those slots while it runs, and
 * return all of them - with no ownership record left - when it finishes. A second identical job
 * must then receive its own fresh slots, never accumulate on top of the first job's, and release
 * them the same way.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Dynamic slots are discarded rather
 * than returned to the fixed pool, so the worker's {@code assignedSlots} map is the only record of
 * what is still in use. A regression that forgets to remove a released dynamic slot (or that
 * short-circuits the release path because "dynamic slots are not reused anyway") leaks one slot per
 * task group per job. Nothing fails at first: the job itself completes, but the worker keeps
 * advertising assigned slots whose task contexts are gone, {@code slot-num} stops meaning anything,
 * and on a long-lived worker the leaked slots accumulate with every job until the resource view
 * (and any capacity-based scheduling built on it) is wrong. The existing dynamic-slot test only
 * documents that a single job is granted many slots without a capacity rejection; it never checks
 * what happens to those slots after the job ends, and every other slot test in the module pins
 * {@code dynamic-slot: false}.
 *
 * <p><b>Determinism.</b> The cluster runs inside the test JVM. The test-only sink parks every
 * writer on its first row, so the job is RUNNING with all of its task groups deployed and its slots
 * assigned while the test reads the slot service, and the bounded source drains only after the test
 * releases the gate. Slot observations are waits on the worker profile rather than sleeps; the
 * second job is submitted only after the first job's slots are observed released, so "no
 * accumulation" cannot be satisfied by a stale read.
 */
@Slf4j
public class DynamicSlotLifecycleIT {

    private static final String CONF_FILE =
            "dynamic-slot/stream_fake_to_dynamic_slot_hold_sink.conf";

    private static final String JOB_NAME = "DynamicSlotLifecycleIT";

    /** Deliberately below the job's task-group count: dynamic mode must not be bounded by it. */
    private static final int SLOT_NUM = 1;

    /** Three chained reader/writer task groups plus the split enumerator. */
    private static final int EXPECTED_TASK_GROUP_SLOTS = 3 + 1;

    /**
     * Rows produced by the fixture: {@code FakeSource} generates {@code row.num} (9) rows for each
     * of the {@code parallelism} (3) readers, i.e. 27 records, and every one of them must be
     * accepted once.
     */
    private static final long EXPECTED_ROWS = 27L;

    private static final long STATE_TIMEOUT_SECONDS = 120;

    private static final long RELEASE_TIMEOUT_SECONDS = 60;

    @Test
    public void testDynamicSlotsAreReleasedBetweenJobs() throws Exception {
        String testClusterName = "DynamicSlotLifecycleIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        // Explicit, so the test keeps documenting dynamic-slot behavior even if the default
        // changes; slot-num is set below any real task-group count on purpose.
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(true);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));

        try {
            node = SeaTunnelServerStarter.createHazelcastInstance(config);
            SeaTunnelServer seaTunnelServer =
                    node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            ResourceManager resourceManager =
                    seaTunnelServer.getCoordinatorService().getResourceManager();
            final com.hazelcast.cluster.Address workerAddress = node.node.address;

            // LOCAL execution mode: this single node is both master and worker.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            resourceManager
                                                    .getRegisterWorker()
                                                    .containsKey(workerAddress),
                                            "the worker must self-register with the resource"
                                                    + " manager"));
            awaitAssignedSlots(seaTunnelServer, 0);
            Assertions.assertTrue(
                    unassignedSlotIds(seaTunnelServer).isEmpty(),
                    "dynamic-slot mode must not pre-partition the worker into fixed slices, but"
                            + " unassigned slots are "
                            + unassignedSlotIds(seaTunnelServer));

            Common.setDeployMode(DeployMode.CLIENT);
            String confPath = TestUtils.getResource(CONF_FILE);
            engineClient = new SeaTunnelClient(clientConfig);

            // (1) Job A: four task groups on a worker whose fixed slot count is one.
            HeldJob jobA = submitHeldJob(engineClient, config, seaTunnelServer, confPath);
            log.info("Job {} owns dynamic slots {}", jobA.jobId, jobA.slotIds);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    jobA.proxy.getJobStatus(),
                    "a dynamic-slot job must be running even though slot-num is smaller than its"
                            + " task-group count");
            assertSlotOwnership(node, seaTunnelServer, jobA.jobId);

            DynamicSlotHoldSink.releaseRows();
            awaitJobStatus(jobA.proxy, JobStatus.FINISHED);
            Assertions.assertEquals(
                    EXPECTED_ROWS,
                    DynamicSlotHoldSink.rowsWritten(),
                    "the held job must accept every row of the bounded source");

            // (2) Every dynamically created slot must be returned when the job ends, and the
            // worker must not keep an ownership record or a fixed slice for it.
            awaitAssignedSlots(seaTunnelServer, 0);
            Assertions.assertTrue(
                    unassignedSlotIds(seaTunnelServer).isEmpty(),
                    "released dynamic slots must not be recycled into the fixed pool, but the"
                            + " worker reports "
                            + unassignedSlotIds(seaTunnelServer));
            assertNoSlotOwnership(node, jobA.jobId);
            awaitJobMasterReleased(seaTunnelServer, jobA.jobId);

            // (3) Job B: a fresh job with the same footprint must get its own dynamic slots and
            // must not accumulate on top of job A's (already released) slots.
            DynamicSlotHoldSink.resetRows();
            HeldJob jobB = submitHeldJob(engineClient, config, seaTunnelServer, confPath);
            log.info("Job {} owns dynamic slots {}", jobB.jobId, jobB.slotIds);
            Assertions.assertEquals(
                    EXPECTED_TASK_GROUP_SLOTS,
                    jobB.slotIds.size(),
                    "the second job must be granted one dynamic slot per task group, got "
                            + jobB.slotIds);
            Assertions.assertTrue(
                    Collections.disjoint(jobA.slotIds, jobB.slotIds),
                    "a released dynamic slot id must not be handed out again, job A slots: "
                            + jobA.slotIds
                            + ", job B slots: "
                            + jobB.slotIds);
            assertSlotOwnership(node, seaTunnelServer, jobB.jobId);

            DynamicSlotHoldSink.releaseRows();
            awaitJobStatus(jobB.proxy, JobStatus.FINISHED);
            Assertions.assertEquals(
                    EXPECTED_ROWS,
                    DynamicSlotHoldSink.rowsWritten(),
                    "the second held job must accept every row of the bounded source");
            awaitAssignedSlots(seaTunnelServer, 0);
            assertNoSlotOwnership(node, jobB.jobId);
            awaitJobMasterReleased(seaTunnelServer, jobB.jobId);
        } finally {
            DynamicSlotHoldSink.releaseRows();
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } finally {
                if (node != null) {
                    node.shutdown();
                }
            }
        }
    }

    /**
     * Submits the held batch job and waits until the worker has granted one dynamic slot per task
     * group, returning the job and the slot ids it owns.
     */
    private static HeldJob submitHeldJob(
            SeaTunnelClient engineClient,
            SeaTunnelConfig config,
            SeaTunnelServer seaTunnelServer,
            String confPath)
            throws Exception {
        DynamicSlotHoldSink.holdRows();
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(JOB_NAME + "-" + System.nanoTime());
        ClientJobProxy job =
                engineClient.createExecutionContext(confPath, jobConfig, config).execute();
        long jobId = job.getJobId();

        awaitJobStatus(job, JobStatus.RUNNING);
        awaitCondition(
                () -> assignedSlotIds(seaTunnelServer).size() == EXPECTED_TASK_GROUP_SLOTS,
                STATE_TIMEOUT_SECONDS,
                "the worker to grant "
                        + EXPECTED_TASK_GROUP_SLOTS
                        + " dynamic slots for job "
                        + jobId
                        + ", currently assigned: "
                        + assignedSlotIds(seaTunnelServer));
        return new HeldJob(job, jobId, assignedSlotIds(seaTunnelServer));
    }

    /**
     * Asserts the worker owns exactly one running dynamic slot per task group of the parked job.
     */
    private static void assertSlotOwnership(
            HazelcastInstanceImpl node, SeaTunnelServer seaTunnelServer, long jobId) {
        WorkerProfile workerProfile = seaTunnelServer.getSlotService().getWorkerProfile();
        SlotProfile[] assignedSlots = workerProfile.getAssignedSlots();
        Assertions.assertNotNull(assignedSlots, "the worker must report its assigned slots");
        Assertions.assertEquals(
                EXPECTED_TASK_GROUP_SLOTS,
                assignedSlots.length,
                "the worker must own one dynamic slot per task group, got "
                        + Arrays.toString(assignedSlots));
        Set<Integer> uniqueSlotIds = new HashSet<>();
        for (SlotProfile slot : assignedSlots) {
            Assertions.assertEquals(
                    jobId,
                    slot.getOwnerJobID(),
                    "a dynamic slot must be owned by the running job, got " + slot);
            Assertions.assertTrue(
                    uniqueSlotIds.add(slot.getSlotID()),
                    "the worker handed out the same dynamic slot twice: " + slot);
        }

        IMap<PipelineLocation, Map<?, SlotProfile>> ownedSlotProfiles =
                node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        int ownedTaskGroups =
                ownedSlotProfiles.entrySet().stream()
                        .filter(entry -> entry.getKey().getJobId() == jobId)
                        .mapToInt(entry -> entry.getValue().size())
                        .sum();
        Assertions.assertEquals(
                EXPECTED_TASK_GROUP_SLOTS,
                ownedTaskGroups,
                "the running job must record exactly one owned slot per task group");
    }

    /** Asserts the job left no entry behind in the distributed slot-ownership map. */
    private static void assertNoSlotOwnership(HazelcastInstanceImpl node, long jobId) {
        IMap<PipelineLocation, Map<?, SlotProfile>> ownedSlotProfiles =
                node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        Set<Long> ownedJobIds =
                ownedSlotProfiles.keySet().stream()
                        .map(PipelineLocation::getJobId)
                        .collect(Collectors.toCollection(TreeSet::new));
        Assertions.assertFalse(
                ownedJobIds.contains(jobId),
                "a finished job must not keep any slot ownership record, owned job ids: "
                        + ownedJobIds);
    }

    private static Set<Integer> assignedSlotIds(SeaTunnelServer seaTunnelServer) {
        WorkerProfile workerProfile = seaTunnelServer.getSlotService().getWorkerProfile();
        SlotProfile[] assignedSlots = workerProfile.getAssignedSlots();
        if (assignedSlots == null) {
            return new TreeSet<>();
        }
        return Arrays.stream(assignedSlots)
                .map(SlotProfile::getSlotID)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static Set<Integer> unassignedSlotIds(SeaTunnelServer seaTunnelServer) {
        WorkerProfile workerProfile = seaTunnelServer.getSlotService().getWorkerProfile();
        SlotProfile[] unassignedSlots = workerProfile.getUnassignedSlots();
        if (unassignedSlots == null) {
            return new TreeSet<>();
        }
        return Arrays.stream(unassignedSlots)
                .map(SlotProfile::getSlotID)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static void awaitAssignedSlots(SeaTunnelServer seaTunnelServer, int expected) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<Integer> assigned = assignedSlotIds(seaTunnelServer);
                            Assertions.assertEquals(
                                    expected,
                                    assigned.size(),
                                    "unexpected number of assigned dynamic slots: " + assigned);
                        });
    }

    private static void awaitJobMasterReleased(SeaTunnelServer seaTunnelServer, long jobId) {
        Awaitility.await()
                .atMost(RELEASE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        seaTunnelServer.getCoordinatorService().getJobMaster(jobId),
                                        "a finished job must release its job master"));
    }

    private static void awaitCondition(
            BooleanSupplier condition, long timeoutSeconds, String description) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> Assertions.assertTrue(condition.getAsBoolean(), description));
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

    /** A submitted job and the dynamic slots it owns while it is parked. */
    private static final class HeldJob {

        private final ClientJobProxy proxy;

        private final long jobId;

        private final Set<Integer> slotIds;

        private HeldJob(ClientJobProxy proxy, long jobId, Set<Integer> slotIds) {
            this.proxy = proxy;
            this.jobId = jobId;
            this.slotIds = slotIds;
        }
    }
}
