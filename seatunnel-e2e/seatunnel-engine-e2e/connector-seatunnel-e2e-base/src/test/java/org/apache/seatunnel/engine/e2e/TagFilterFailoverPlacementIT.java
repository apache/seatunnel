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
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.config.MemberAttributeConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Guards the Zeta engine contract that a job's {@code tag_filter} still constrains slot placement
 * when the worker hosting the job is lost and its pipeline must allocate fresh slots from its last
 * completed checkpoint.
 *
 * <p>The cluster has one master-only member, one non-matching worker ({@code team-a}, eight fixed
 * slots) and one matching worker ({@code team-b}, six fixed slots). A streaming {@code FakeSource
 * -> Console} job declares {@code tag_filter { team = "team-b" }} and needs three fixed slots. It
 * must be placed entirely on the matching worker while both workers are idle.
 *
 * <p>A second matching worker then joins so the original task-hosting worker can fail with a place
 * to restore. A second tag-filtered streaming job (the holder) starts after that join and occupies
 * three slots on the new matching worker: with the original matching worker already holding three
 * of its six slots, the fresh per-job SLOT_RATIO state prefers the empty matching worker. The
 * original matching worker is then shut down. The target job's slots disappear with it, so the
 * restored pipeline must request three fresh slots. At that point the only workers are the
 * non-matching worker with eight free slots (usage 0) and the replacement matching worker with
 * three of six slots used by the holder (usage 0.5). If the restore path dropped the tag filter,
 * SLOT_RATIO would choose the excluded worker deterministically. The restored target must instead
 * stay entirely on the matching worker, complete a newer checkpoint, and leave the holder running.
 * Cancelling the target must release only its slots; cancelling the holder must return both fixed
 * pools to their full original capacity.
 *
 * <p>Why this is a boundary with real regression risk: {@code tag_filter} controls hardware and
 * data isolation, but an incorrect placement still produces correct rows and a healthy-looking job.
 * The only observable damage is that work runs on a worker the operator explicitly excluded. A
 * worker-loss restore rebuilds the physical plan and asks the resource manager for all of the lost
 * task-group slots, so dropping the filter there is plausible and otherwise silent. Existing
 * coverage does not reach this path: {@code TagFilterLateWorkerPlacementIT} checks initial waiting
 * when a matching worker joins later, {@code RuntimeWorkerTagUpdateIT} checks tags changed while a
 * job is pending, and the general worker-loss failover E2Es use untagged workers. None asserts that
 * a checkpoint-restored job preserves its placement constraint after its task-hosting worker dies.
 *
 * <p>Source and sink are simple fixtures. Every assertion is about scheduling, slot ownership, job
 * lifecycle and checkpoint continuity, never about connector, transform or SQL semantics.
 */
@Slf4j
public class TagFilterFailoverPlacementIT {

    private static final String CONF_FILE =
            "tag-filter-failover/stream_fake_to_console_tag_filtered_checkpointed.conf";

    private static final String MATCHING_TEAM = "team-b";
    private static final String NON_MATCHING_TEAM = "team-a";
    private static final String MASTER_TEAM = "team-master";

    private static final int MATCHING_SLOTS = 6;
    private static final int NON_MATCHING_SLOTS = 8;

    /** One enumerator and two reader/writer task groups for parallelism two. */
    private static final int EXPECTED_JOB_SLOTS = 3;

    private static final int PIPELINE_ID = 1;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;
    private static final long JOB_TIMEOUT_SECONDS = 180L;
    private static final long FAILOVER_TIMEOUT_SECONDS = 240L;
    private static final long TERMINAL_TIMEOUT_SECONDS = 120L;
    private static final long CONTROL_CALL_TIMEOUT_SECONDS = 30L;
    private static final long POLL_INTERVAL_MILLIS = 200L;

    @Test
    public void testTagFilteredPlacementSurvivesWorkerLossRestore() throws Exception {
        String clusterName =
                TestUtils.getClusterName(
                        "TagFilterFailoverPlacementIT_" + System.currentTimeMillis());
        int hazelcastPort = TestUtils.getAvailablePort(100);

        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl nonMatchingWorker = null;
        HazelcastInstanceImpl initialMatchingWorker = null;
        HazelcastInstanceImpl replacementMatchingWorker = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy targetJob = null;
        ClientJobProxy holderJob = null;
        ExecutorService boundedClientCalls = boundedClientCallExecutor();

        try {
            SeaTunnelConfig masterConfig =
                    nodeConfig(clusterName, hazelcastPort, MASTER_TEAM, MATCHING_SLOTS);
            SeaTunnelConfig nonMatchingWorkerConfig =
                    nodeConfig(clusterName, hazelcastPort, NON_MATCHING_TEAM, NON_MATCHING_SLOTS);
            SeaTunnelConfig initialMatchingWorkerConfig =
                    nodeConfig(clusterName, hazelcastPort, MATCHING_TEAM, MATCHING_SLOTS);
            SeaTunnelConfig replacementMatchingWorkerConfig =
                    nodeConfig(clusterName, hazelcastPort, MATCHING_TEAM, MATCHING_SLOTS);

            master = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            awaitCoordinatorActive(master);
            nonMatchingWorker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(nonMatchingWorkerConfig);
            initialMatchingWorker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            initialMatchingWorkerConfig);

            awaitClusterSize(master, 3);
            awaitWorkerCount(master, NON_MATCHING_TEAM, 1);
            awaitWorkerCount(master, MATCHING_TEAM, 1);
            awaitUnassignedSlotCount(master, NON_MATCHING_TEAM, NON_MATCHING_SLOTS);
            awaitUnassignedSlotCount(master, MATCHING_TEAM, MATCHING_SLOTS);

            Address nonMatchingAddress =
                    nonMatchingWorker.getCluster().getLocalMember().getAddress();
            Address initialMatchingAddress =
                    initialMatchingWorker.getCluster().getLocalMember().getAddress();

            Common.setDeployMode(DeployMode.CLIENT);
            engineClient = new SeaTunnelClient(clientConfig(clusterName, master));
            JobClient jobClient = engineClient.createJobClient();

            JobConfig targetConfig = new JobConfig();
            targetConfig.setName("tag-filtered-worker-loss-target");
            targetJob =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), targetConfig, masterConfig)
                            .execute();
            long targetJobId = targetJob.getJobId();

            awaitJobStatus(targetJob, JobStatus.RUNNING);
            awaitCheckpoint(jobClient, targetJobId, 1L, "before the matching worker loss");
            awaitJobPlacement(
                    master,
                    targetJobId,
                    initialMatchingAddress,
                    nonMatchingAddress,
                    "while only one matching worker exists");

            // A replacement matching worker joins while the target is still on the original
            // matching worker. The holder is the second tagged job: the original worker has three
            // of six slots assigned, so its fresh per-job SLOT_RATIO state prefers the empty
            // replacement and leaves the target job where it is.
            replacementMatchingWorker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            replacementMatchingWorkerConfig);
            awaitClusterSize(master, 4);
            awaitWorkerCount(master, MATCHING_TEAM, 2);
            awaitUnassignedSlotCount(
                    master, MATCHING_TEAM, MATCHING_SLOTS * 2 - EXPECTED_JOB_SLOTS);
            Address replacementMatchingAddress =
                    replacementMatchingWorker.getCluster().getLocalMember().getAddress();

            JobConfig holderConfig = new JobConfig();
            holderConfig.setName("tag-filtered-worker-loss-holder");
            holderJob =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), holderConfig, masterConfig)
                            .execute();
            long holderJobId = holderJob.getJobId();

            awaitJobStatus(holderJob, JobStatus.RUNNING);
            awaitJobPlacement(
                    master,
                    holderJobId,
                    replacementMatchingAddress,
                    nonMatchingAddress,
                    "for the holder job before the target worker is lost");
            awaitJobPlacement(
                    master,
                    targetJobId,
                    initialMatchingAddress,
                    nonMatchingAddress,
                    "for the target before its worker is lost");
            awaitCheckpoint(jobClient, holderJobId, 1L, "for the holder job");

            long targetCheckpointBeforeWorkerLoss = newestCheckpointId(jobClient, targetJobId);
            Assertions.assertTrue(
                    targetCheckpointBeforeWorkerLoss > 0,
                    "the target must have a completed checkpoint before its worker dies");

            log.info(
                    "Shutting down the matching worker {} that hosts target {}; replacement {}"
                            + " hosts holder {}",
                    initialMatchingAddress,
                    targetJobId,
                    replacementMatchingAddress,
                    holderJobId);
            initialMatchingWorker.shutdown();
            initialMatchingWorker = null;

            awaitClusterSize(master, 3);
            awaitWorkerCount(master, MATCHING_TEAM, 1);
            awaitWorkerCount(master, NON_MATCHING_TEAM, 1);

            awaitRestoredOnReplacement(
                    targetJob,
                    holderJob,
                    jobClient,
                    master,
                    targetJobId,
                    holderJobId,
                    replacementMatchingAddress,
                    nonMatchingAddress,
                    targetCheckpointBeforeWorkerLoss);

            runWithinDeadline(
                    boundedClientCalls,
                    "cancel the restored target job",
                    CONTROL_CALL_TIMEOUT_SECONDS,
                    targetJob::cancelJob);
            awaitJobStatus(targetJob, JobStatus.CANCELED);
            awaitTargetReleasedWhileHolderRemains(
                    master,
                    targetJobId,
                    holderJobId,
                    replacementMatchingAddress,
                    nonMatchingAddress,
                    holderJob);

            runWithinDeadline(
                    boundedClientCalls,
                    "cancel the holder job",
                    CONTROL_CALL_TIMEOUT_SECONDS,
                    holderJob::cancelJob);
            awaitJobStatus(holderJob, JobStatus.CANCELED);
            awaitEmptyFixedSlotPools(master);
        } finally {
            final ClientJobProxy targetToCancel = targetJob;
            if (targetToCancel != null) {
                runQuietly(
                        "cancel target job",
                        () ->
                                runWithinDeadline(
                                        boundedClientCalls,
                                        "cancel target job",
                                        CONTROL_CALL_TIMEOUT_SECONDS,
                                        targetToCancel::cancelJob));
            }
            final ClientJobProxy holderToCancel = holderJob;
            if (holderToCancel != null) {
                runQuietly(
                        "cancel holder job",
                        () ->
                                runWithinDeadline(
                                        boundedClientCalls,
                                        "cancel holder job",
                                        CONTROL_CALL_TIMEOUT_SECONDS,
                                        holderToCancel::cancelJob));
            }
            final SeaTunnelClient clientToClose = engineClient;
            if (clientToClose != null) {
                runQuietly("close engine client", clientToClose::close);
            }
            final HazelcastInstanceImpl replacementToStop = replacementMatchingWorker;
            if (replacementToStop != null) {
                runQuietly("shut down replacement matching worker", replacementToStop::shutdown);
            }
            final HazelcastInstanceImpl initialToStop = initialMatchingWorker;
            if (initialToStop != null) {
                runQuietly("shut down initial matching worker", initialToStop::shutdown);
            }
            final HazelcastInstanceImpl nonMatchingToStop = nonMatchingWorker;
            if (nonMatchingToStop != null) {
                runQuietly("shut down non-matching worker", nonMatchingToStop::shutdown);
            }
            final HazelcastInstanceImpl masterToStop = master;
            if (masterToStop != null) {
                runQuietly("shut down master", masterToStop::shutdown);
            }
            boundedClientCalls.shutdownNow();
        }
    }

    private static SeaTunnelConfig nodeConfig(
            String clusterName, int hazelcastPort, String team, int slotNum) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
        config.getHazelcastConfig().getNetworkConfig().setPort(hazelcastPort);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(slotNum);
        config.getEngineConfig()
                .getSlotServiceConfig()
                .setAllocateStrategy(AllocateStrategy.SLOT_RATIO);

        MemberAttributeConfig tags = new MemberAttributeConfig();
        tags.setAttribute("team", team);
        config.getHazelcastConfig().setMemberAttributeConfig(tags);
        return config;
    }

    private static ClientConfig clientConfig(String clusterName, HazelcastInstanceImpl master) {
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(clusterName);
        clientConfig
                .getNetworkConfig()
                .setAddresses(Collections.singletonList(memberAddress(master)));
        clientConfig.getNetworkConfig().setConnectionTimeout(10_000);
        return clientConfig;
    }

    private static String memberAddress(HazelcastInstanceImpl node) {
        Address address = node.getCluster().getLocalMember().getAddress();
        return address.getHost() + ":" + address.getPort();
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedSize) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSize,
                                        node.getCluster().getMembers().size(),
                                        "unexpected cluster size"));
    }

    private static void awaitCoordinatorActive(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        isCoordinatorActive(node),
                                        "the master must become the active coordinator"));
    }

    private static boolean isCoordinatorActive(HazelcastInstanceImpl node) {
        if (node == null || !node.getLifecycleService().isRunning()) {
            return false;
        }
        try {
            return seaTunnelServer(node).getCoordinatorService().isCoordinatorActive();
        } catch (SeaTunnelEngineException e) {
            return false;
        }
    }

    private static void awaitWorkerCount(
            HazelcastInstanceImpl master, String team, int expectedCount) {
        Map<String, String> tagFilter = Collections.singletonMap("team", team);
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedCount,
                                        resourceManager(master).workerCount(tagFilter),
                                        "unexpected worker count for " + tagFilter));
    }

    private static void awaitUnassignedSlotCount(
            HazelcastInstanceImpl master, String team, int expectedCount) {
        Map<String, String> tagFilter = Collections.singletonMap("team", team);
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedCount,
                                        resourceManager(master)
                                                .getUnassignedSlots(tagFilter)
                                                .size(),
                                        "unexpected unassigned slot count for " + tagFilter));
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        safeJobStatus(job),
                                        "unexpected status for job " + job.getJobId()));
    }

    private static JobStatus safeJobStatus(ClientJobProxy job) {
        try {
            return job.getJobStatus();
        } catch (Exception e) {
            log.info("Job {} status is not readable yet: {}", job.getJobId(), e.getMessage());
            return null;
        }
    }

    private static void awaitCheckpoint(
            JobClient jobClient, long jobId, long requiredId, String description) {
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobPipelineCheckpointData newest = newestCheckpoint(jobClient, jobId);
                            Assertions.assertNotNull(
                                    newest,
                                    "no completed checkpoint " + description + " for job " + jobId);
                            Assertions.assertTrue(
                                    newest.getCheckpointId() >= requiredId,
                                    "latest checkpoint "
                                            + newest.getCheckpointId()
                                            + " is older than required id "
                                            + requiredId
                                            + " "
                                            + description);
                        });
    }

    private static void awaitJobPlacement(
            HazelcastInstanceImpl master,
            long jobId,
            Address matchingAddress,
            Address nonMatchingAddress,
            String description) {
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            assertJobSlotsAreOn(
                                    master,
                                    jobId,
                                    matchingAddress,
                                    nonMatchingAddress,
                                    description);
                            List<SlotProfile> nonMatchingSlots =
                                    resourceManager(master)
                                            .getAssignedSlots(
                                                    Collections.singletonMap(
                                                            "team", NON_MATCHING_TEAM));
                            Assertions.assertTrue(
                                    nonMatchingSlots.isEmpty(),
                                    "no slot may be assigned on the non-matching worker "
                                            + description
                                            + ": "
                                            + nonMatchingSlots);
                        });
    }

    private static void assertJobSlotsAreOn(
            HazelcastInstanceImpl master,
            long jobId,
            Address matchingAddress,
            Address nonMatchingAddress,
            String description) {
        List<SlotProfile> assigned =
                resourceManager(master).getAssignedSlots(Collections.emptyMap());
        List<SlotProfile> jobSlots =
                assigned.stream()
                        .filter(slot -> slot.getOwnerJobID() == jobId)
                        .collect(Collectors.toList());

        Assertions.assertEquals(
                EXPECTED_JOB_SLOTS,
                jobSlots.size(),
                "all expected task-group slots must be assigned " + description + ": " + jobSlots);
        for (SlotProfile slot : jobSlots) {
            Assertions.assertEquals(
                    matchingAddress,
                    slot.getWorker(),
                    "every fixed slot of the tag-filtered job must remain on the matching worker "
                            + description
                            + ": "
                            + slot);
            Assertions.assertNotEquals(
                    nonMatchingAddress,
                    slot.getWorker(),
                    "the non-matching worker must never own a slot of the tag-filtered job "
                            + description);
        }
    }

    private static void awaitRestoredOnReplacement(
            ClientJobProxy targetJob,
            ClientJobProxy holderJob,
            JobClient jobClient,
            HazelcastInstanceImpl master,
            long targetJobId,
            long holderJobId,
            Address replacementAddress,
            Address nonMatchingAddress,
            long targetCheckpointBeforeWorkerLoss) {
        AtomicLong restoredCheckpointBaseline = new AtomicLong();
        Awaitility.await()
                .atMost(FAILOVER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.RUNNING,
                                    safeJobStatus(targetJob),
                                    "the target must resume as RUNNING after its worker is lost");
                            assertJobSlotsAreOn(
                                    master,
                                    targetJobId,
                                    replacementAddress,
                                    nonMatchingAddress,
                                    "after the task-hosting worker loss");
                            Assertions.assertEquals(
                                    JobStatus.RUNNING,
                                    safeJobStatus(holderJob),
                                    "the holder must remain RUNNING after the target restores");
                            assertJobSlotsAreOn(
                                    master,
                                    holderJobId,
                                    replacementAddress,
                                    nonMatchingAddress,
                                    "for the holder after the target restores");
                            JobPipelineCheckpointData newest =
                                    newestCheckpoint(jobClient, targetJobId);
                            Assertions.assertNotNull(
                                    newest,
                                    "the restored target must still expose its completed"
                                            + " checkpoints");
                            Assertions.assertTrue(
                                    newest.getCheckpointId() >= targetCheckpointBeforeWorkerLoss,
                                    "the restored target must still expose checkpoint "
                                            + targetCheckpointBeforeWorkerLoss
                                            + " or a later one, but its newest is "
                                            + newest.getCheckpointId());
                            restoredCheckpointBaseline.set(newest.getCheckpointId());
                        });
        // Record the baseline only after the restored placement is observed. A checkpoint that
        // completed between the pre-shutdown sample and the worker loss must not satisfy the
        // post-restore continuity check.
        awaitCheckpoint(
                jobClient,
                targetJobId,
                restoredCheckpointBaseline.get() + 1,
                "after the restored target was placed on the replacement worker");
    }

    private static void awaitTargetReleasedWhileHolderRemains(
            HazelcastInstanceImpl master,
            long targetJobId,
            long holderJobId,
            Address replacementAddress,
            Address nonMatchingAddress,
            ClientJobProxy holderJob) {
        Awaitility.await()
                .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<SlotProfile> assigned =
                                    resourceManager(master)
                                            .getAssignedSlots(Collections.emptyMap());
                            Assertions.assertTrue(
                                    assigned.stream()
                                            .noneMatch(slot -> slot.getOwnerJobID() == targetJobId),
                                    "the cancelled target must release every fixed slot");
                            assertJobSlotsAreOn(
                                    master,
                                    holderJobId,
                                    replacementAddress,
                                    nonMatchingAddress,
                                    "after the target was cancelled");
                            Assertions.assertEquals(
                                    JobStatus.RUNNING,
                                    safeJobStatus(holderJob),
                                    "cancelling the target must not stop the holder");
                        });
    }

    private static void awaitEmptyFixedSlotPools(HazelcastInstanceImpl master) {
        Awaitility.await()
                .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<SlotProfile> assigned =
                                    resourceManager(master)
                                            .getAssignedSlots(Collections.emptyMap());
                            Assertions.assertTrue(
                                    assigned.isEmpty(),
                                    "cancelling both restored jobs must release every fixed slot: "
                                            + assigned);
                            Assertions.assertEquals(
                                    MATCHING_SLOTS,
                                    resourceManager(master)
                                            .getUnassignedSlots(
                                                    Collections.singletonMap("team", MATCHING_TEAM))
                                            .size(),
                                    "the replacement matching worker's full pool must be free");
                            Assertions.assertEquals(
                                    NON_MATCHING_SLOTS,
                                    resourceManager(master)
                                            .getUnassignedSlots(
                                                    Collections.singletonMap(
                                                            "team", NON_MATCHING_TEAM))
                                            .size(),
                                    "the non-matching worker's full pool must be free");
                        });
    }

    private static JobPipelineCheckpointData newestCheckpoint(JobClient jobClient, long jobId) {
        List<JobPipelineCheckpointData> checkpoints;
        try {
            checkpoints = jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT);
        } catch (Exception e) {
            log.debug("Checkpoint data is not available yet: {}", e.getMessage());
            return null;
        }
        if (checkpoints == null) {
            return null;
        }
        return checkpoints.stream()
                .filter(data -> data.getPipelineId() == PIPELINE_ID)
                .max(Comparator.comparingLong(JobPipelineCheckpointData::getCheckpointId))
                .orElse(null);
    }

    private static long newestCheckpointId(JobClient jobClient, long jobId) {
        JobPipelineCheckpointData newest = newestCheckpoint(jobClient, jobId);
        return newest == null ? 0L : newest.getCheckpointId();
    }

    private static ResourceManager resourceManager(HazelcastInstanceImpl node) {
        return seaTunnelServer(node).getCoordinatorService().getResourceManager();
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    /**
     * Runs one client control call on a test-owned daemon executor and waits with a deadline.
     *
     * <p>A client call that joins a master-bound future can otherwise block the test thread when
     * the current master is gone, preventing teardown from running.
     */
    private static void runWithinDeadline(
            ExecutorService executor, String description, long timeoutSeconds, Runnable task)
            throws Exception {
        Future<?> future = executor.submit(task);
        try {
            future.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new AssertionError(
                    "Timed out after " + timeoutSeconds + "s waiting for " + description, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new IllegalStateException(description + " failed", cause);
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for " + description, e);
        }
    }

    private static void runQuietly(String description, ExceptionRunnable cleanup) {
        try {
            cleanup.run();
        } catch (Throwable e) {
            log.warn("Teardown step '{}' failed; continuing with teardown", description, e);
        }
    }

    @FunctionalInterface
    private interface ExceptionRunnable {
        void run() throws Exception;
    }

    private static ExecutorService boundedClientCallExecutor() {
        return Executors.newCachedThreadPool(
                runnable -> {
                    Thread thread =
                            new Thread(runnable, "TagFilterFailoverPlacementIT-client-call");
                    thread.setDaemon(true);
                    return thread;
                });
    }
}
