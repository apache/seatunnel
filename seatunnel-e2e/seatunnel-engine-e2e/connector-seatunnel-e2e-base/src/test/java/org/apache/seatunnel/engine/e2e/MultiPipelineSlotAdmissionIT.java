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
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.multipipelineadmission.AdmissionProbe;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.diagnostic.PendingJobDiagnostic;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.StandaloneResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * End-to-end coverage for the atomic slot admission of a multi-pipeline job on the Zeta engine.
 *
 * <p><b>The contract.</b> Resource pre-application happens before any task of a job is deployed,
 * and it covers every pipeline of the job. When only part of a multi-pipeline job can be resourced,
 * the job as a whole must stay {@code PENDING}: the pipelines that could be resourced must not
 * start executing, the slots granted to them must return to the fixed-slot pool, and the job must
 * not be admitted until one capacity release grants every pipeline at once. Concretely, on a worker
 * with five fixed slots where a one-pipeline streaming job owns two of them:
 *
 * <ol>
 *   <li>a two-pipeline job needs four slots, so its pre-apply can satisfy the first pipeline plus
 *       part of the second one and then fails on the remaining task group; the job must report
 *       {@code PENDING}, be the single entry of the pending queue, and neither of its sink writers
 *       may ever be opened while it waits. {@code PENDING} alone is only a queue membership flag,
 *       so every observation window first has to be acknowledged from the coordinator's per-job
 *       pending diagnostic: it is written after a whole-job pre-apply of that job returned
 *       unsuccessfully, which is what proves the scheduler reached the boundary at all;
 *   <li>the slots of the satisfied pipeline must go back to the pool on every retry cycle. Right
 *       after each acknowledged attempt the worker's live slot pool must be back to its two-slot
 *       baseline, and the next attempt is only acknowledged once that release was observed, so a
 *       job that keeps a partial grant silently shrinks the pool until the cluster is restarted;
 *   <li>cancelling the holder must admit the queued job with all four slots, both of its pipelines
 *       must write rows, the job must keep running over a stability window, and no pipeline may be
 *       lost;
 *   <li>cancelling the admitted job must restore the baseline exactly: no assigned slot, all five
 *       slots free, the whole max heap advertised as unassigned, no slot ownership and no job
 *       master left behind.
 * </ol>
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The all-or-nothing admission is
 * implemented by {@code JobMaster#preApplyResources} joining every task group's future across all
 * pipelines and releasing the successful ones when the last future fails. It is easy to refactor
 * that loop into per-pipeline admission (which would start a half-resourced job), into a partial
 * release (which would leak capacity on every three-second retry), or into an admission that only
 * checks the first pipeline. None of these failures is visible from the job's own terminal state:
 * they either run a job that should have waited or make a later healthy job {@code PENDING} forever
 * under the default {@code WAIT} strategy.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SeaTunnelSlotIT} covers a
 * single-pipeline job whose task groups exceed the pool, and {@code WaitStrategyQueuedJobHandoffIT}
 * (PR #13707) covers single-pipeline waiters releasing a partial grant during queue handoff;
 * neither has a sibling pipeline that could start while the job is not admitted. {@code
 * SplitClusterPendingJobLifecycleFailoverIT} drives pending jobs through master changes and
 * capacity growth, not through a partially satisfiable multi-pipeline job. No existing engine E2E
 * asserts that a pipeline of a multi-pipeline job stays undeployed while a sibling pipeline cannot
 * be resourced, nor that the job is admitted as a whole afterwards.
 */
public class MultiPipelineSlotAdmissionIT {

    private static final String HOLDER_CONF = "multipipeline-admission/holder_streaming.conf";
    private static final String TARGET_CONF = "multipipeline-admission/two_pipeline_streaming.conf";

    private static final String HOLDER_LABEL = "holder";
    private static final String PIPELINE_A_LABEL = "pipeline-a";
    private static final String PIPELINE_B_LABEL = "pipeline-b";

    /**
     * The worker is deliberately larger than the holder but smaller than the two-pipeline target: a
     * parallel-1 streaming pipeline with a committer-less sink owns two fixed slots on the worker,
     * so the holder owns two of the five slots and leaves room for exactly one satisfied pipeline
     * of the target job.
     */
    private static final int FIXED_SLOT_NUM = 5;

    /** Slots of one parallel-1 streaming pipeline with a committer-less sink. */
    private static final int SLOTS_PER_PIPELINE = 2;

    private static final int SLOTS_PER_TARGET_JOB = 2 * SLOTS_PER_PIPELINE;

    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120;
    private static final long CAPACITY_TIMEOUT_SECONDS = 60;

    /** Bounded wait for one retry cycle of the pending scheduler. */
    private static final long PENDING_ATTEMPT_TIMEOUT_SECONDS = 60;

    /**
     * Number of pending-scheduler retry cycles the test acknowledges. Every cycle is one whole-job
     * pre-apply under the holder's capacity pressure, and every cycle has to return its partial
     * grant before the next one is accepted, so acknowledging cycles covers several three-second
     * retries with evidence instead of inferring them from elapsed time.
     */
    private static final int ACKNOWLEDGED_ATTEMPTS = 3;

    /** Bounded wait for the pool to be back at its baseline right after an acknowledged attempt. */
    private static final long SLOT_RELEASE_TIMEOUT_SECONDS = 15;

    private static final long STABILITY_WINDOW_SECONDS = 3;

    @Test
    public void testMultiPipelineJobIsAdmittedAtomicallyAgainstFixedSlotPool() throws Exception {
        String testClusterName =
                "MultiPipelineSlotAdmissionIT"
                        + "_testMultiPipelineJobIsAdmittedAtomicallyAgainstFixedSlotPool";
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy holderJob = null;
        ClientJobProxy targetJob = null;

        try {
            SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
            configureFixedSlotWaitCluster(seaTunnelConfig);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            final HazelcastInstanceImpl finalNode = node;

            final long maxHeap = Runtime.getRuntime().maxMemory();
            final long slotHeap = maxHeap / FIXED_SLOT_NUM;

            Awaitility.await()
                    .atMost(CAPACITY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                WorkerProfile profile = currentWorkerProfile(finalNode);
                                Assertions.assertEquals(
                                        maxHeap,
                                        profile.getUnassignedResource().getHeapMemory().getBytes(),
                                        "A fresh fixed-slot worker must advertise its whole max heap");
                                Assertions.assertEquals(
                                        FIXED_SLOT_NUM,
                                        profile.getUnassignedSlots().length,
                                        "A fresh fixed-slot worker must advertise every slot as free");
                                Assertions.assertEquals(
                                        0,
                                        profile.getAssignedSlots().length,
                                        "No slot may be assigned before the first job");
                            });

            // A previous master died between the worker grant and its ownership write.
            SeaTunnelServer server =
                    node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Assertions.assertNotNull(
                    server.getSlotService()
                            .requestSlot(8_000_005L, new ResourceProfile())
                            .getSlotProfile());
            StandaloneResourceManager successor =
                    new StandaloneResourceManager(
                            node.node.getNodeEngine(), seaTunnelConfig.getEngineConfig());
            try {
                successor.init();
                Assertions.assertEquals(
                        FIXED_SLOT_NUM, liveWorkerProfile(node).getUnassignedSlots().length);
                Assertions.assertEquals(
                        FIXED_SLOT_NUM,
                        successor
                                .getRegisterWorker()
                                .get(node.node.address)
                                .getUnassignedSlots()
                                .length);
            } finally {
                successor.close();
            }

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            AdmissionProbe.reset();

            // The holder occupies part of the pool and stays RUNNING for the whole scenario.
            holderJob =
                    submitJob(
                            engineClient,
                            seaTunnelConfig,
                            TestUtils.getResource(HOLDER_CONF),
                            "slot_admission_holder");
            assertJobStatusWithTimeout(holderJob, JobStatus.RUNNING);
            final long holderJobId = holderJob.getJobId();
            assertAssignedSlots(finalNode, holderJobId, SLOTS_PER_PIPELINE, slotHeap);
            Awaitility.await()
                    .atMost(CAPACITY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            AdmissionProbe.rowsWritten(HOLDER_LABEL) > 0,
                                            "The holder pipeline must actually execute"));

            // The target needs the whole pool. Only one of its two pipelines can be pre-applied
            // while the holder runs, so the job must wait instead of starting that pipeline.
            targetJob =
                    submitJob(
                            engineClient,
                            seaTunnelConfig,
                            TestUtils.getResource(TARGET_CONF),
                            "slot_admission_target");
            final ClientJobProxy finalTargetJob = targetJob;
            final long targetJobId = finalTargetJob.getJobId();
            assertJobStatusWithTimeout(targetJob, JobStatus.PENDING);

            // A PENDING status only says that the job sits in the pending queue; it does not prove
            // that the scheduler ever evaluated its resources. Every retry cycle is therefore
            // acknowledged from the coordinator's per-job pending diagnostic, and the partial
            // grant of the acknowledged attempt has to be back in the pool before the next attempt
            // is accepted. A scheduler that never reaches the boundary and a grant that is never
            // returned both fail here instead of hiding behind a queue flag or an earlier sample.
            for (int attempt = 1; attempt <= ACKNOWLEDGED_ATTEMPTS; attempt++) {
                awaitAcknowledgedUnderCapacityAttempt(
                        finalNode, finalTargetJob, targetJobId, holderJobId, attempt);
                assertAttemptGrantsReturnedToPool(
                        finalNode, finalTargetJob, holderJobId, maxHeap, slotHeap, attempt);
            }

            // Releasing the holder must admit the whole target job, not one pipeline at a time.
            holderJob.cancelJob();
            assertJobStatusWithTimeout(holderJob, JobStatus.CANCELED);
            assertJobStatusWithTimeout(targetJob, JobStatus.RUNNING);
            assertAssignedSlots(finalNode, targetJobId, SLOTS_PER_TARGET_JOB, slotHeap);
            Awaitility.await()
                    .atMost(CAPACITY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        AdmissionProbe.rowsWritten(PIPELINE_A_LABEL) > 0,
                                        "The first pipeline must execute after admission");
                                Assertions.assertTrue(
                                        AdmissionProbe.rowsWritten(PIPELINE_B_LABEL) > 0,
                                        "The second pipeline must execute after admission");
                            });
            Awaitility.await()
                    .during(STABILITY_WINDOW_SECONDS, TimeUnit.SECONDS)
                    .atMost(STABILITY_WINDOW_SECONDS + 15, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING,
                                            finalTargetJob.getJobStatus(),
                                            "The admitted job must stay RUNNING"));

            // Cancelling the admitted job has to return the pool to its exact baseline.
            targetJob.cancelJob();
            assertJobStatusWithTimeout(targetJob, JobStatus.CANCELED);
            assertPoolRestored(finalNode, targetJobId, maxHeap);
            assertPoolRestored(finalNode, holderJobId, maxHeap);
            Assertions.assertEquals(
                    0,
                    getCoordinatorService(finalNode).getPendingJobCount(),
                    "No job may stay in the pending queue after the scenario");
        } finally {
            cancelQuietly(targetJob);
            cancelQuietly(holderJob);
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
        }
    }

    /** Returns the status the coordinator exposes for a running job. */
    private static JobStatus holderJobStatus(HazelcastInstanceImpl node, long jobId) {
        return getCoordinatorService(node).getJobMaster(jobId).getPhysicalPlan().getJobStatus();
    }

    private static void assertAssignedSlots(
            HazelcastInstanceImpl node, long jobId, int expectedSlots, long slotHeap) {
        Awaitility.await()
                .atMost(CAPACITY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = currentWorkerProfile(node);
                            Assertions.assertEquals(
                                    expectedSlots,
                                    profile.getAssignedSlots().length,
                                    "The job must own exactly one fixed slot per task group");
                            Assertions.assertEquals(
                                    expectedSlots,
                                    ownedSlotProfilesOf(node, jobId).values().stream()
                                            .mapToLong(Map::size)
                                            .sum(),
                                    "The persisted slot ownership must match the assigned slots");
                            Assertions.assertEquals(
                                    new java.util.HashSet<>(
                                            java.util.Arrays.asList(profile.getAssignedSlots())),
                                    ownedSlotProfilesOf(node, jobId).values().stream()
                                            .flatMap(slots -> slots.values().stream())
                                            .collect(java.util.stream.Collectors.toSet()),
                                    "Each published grant must match a live worker allocation");
                        });
        long ownedHeap =
                ownedSlotProfilesOf(node, jobId).values().stream()
                        .flatMap(slots -> slots.values().stream())
                        .mapToLong(slot -> slot.getResourceProfile().getHeapMemory().getBytes())
                        .sum();
        Assertions.assertEquals(
                (long) expectedSlots * slotHeap,
                ownedHeap,
                "Every assigned slot must carry one equal fixed heap slice");
    }

    private static void assertPoolRestored(HazelcastInstanceImpl node, long jobId, long maxHeap) {
        Awaitility.await()
                .atMost(CAPACITY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = currentWorkerProfile(node);
                            Assertions.assertEquals(
                                    0,
                                    profile.getAssignedSlots().length,
                                    "A terminal job must not keep any slot assigned");
                            Assertions.assertEquals(
                                    FIXED_SLOT_NUM,
                                    profile.getUnassignedSlots().length,
                                    "A terminal job must return every slot to the free pool");
                            Assertions.assertEquals(
                                    maxHeap,
                                    profile.getUnassignedResource().getHeapMemory().getBytes(),
                                    "A terminal job must restore the whole max heap as unassigned");
                        });
        Awaitility.await()
                .atMost(CAPACITY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        ownedSlotProfilesOf(node, jobId).isEmpty(),
                                        "A terminal job must not leave slot ownership behind"));
        Awaitility.await()
                .atMost(CAPACITY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        getCoordinatorService(node).getJobMaster(jobId),
                                        "The coordinator must release the job master of a terminal job"));
    }

    private static Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesOf(
            HazelcastInstanceImpl node, long jobId) {
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfiles =
                node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> owned = new HashMap<>();
        ownedSlotProfiles
                .entrySet()
                .forEach(
                        entry -> {
                            if (entry.getKey().getJobId() == jobId) {
                                owned.put(entry.getKey(), entry.getValue());
                            }
                        });
        return owned;
    }

    private static WorkerProfile currentWorkerProfile(HazelcastInstanceImpl node) {
        WorkerProfile profile = getResourceManager(node).getRegisterWorker().get(node.node.address);
        Assertions.assertNotNull(
                profile, "The local worker must be registered with the resource manager");
        return profile;
    }

    private static void assertJobStatusWithTimeout(ClientJobProxy job, JobStatus expected) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(() -> Assertions.assertEquals(expected, job.getJobStatus()));
    }

    private static void cancelQuietly(ClientJobProxy job) {
        if (job == null) {
            return;
        }
        try {
            job.cancelJob();
        } catch (Exception ignored) {
            // best-effort cleanup: the cluster is shut down right after this call
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        return seaTunnelConfig;
    }

    private static void configureFixedSlotWaitCluster(SeaTunnelConfig seaTunnelConfig) {
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(FIXED_SLOT_NUM);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
    }

    private static ClientJobProxy submitJob(
            SeaTunnelClient engineClient,
            SeaTunnelConfig seaTunnelConfig,
            String jobConfigFile,
            String jobName)
            throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        return engineClient
                .createExecutionContext(jobConfigFile, jobConfig, seaTunnelConfig)
                .execute();
    }

    private static ResourceManager getResourceManager(HazelcastInstanceImpl node) {
        return getCoordinatorService(node).getResourceManager();
    }

    private static CoordinatorService getCoordinatorService(HazelcastInstanceImpl node) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService();
    }

    /**
     * Waits until the pending scheduler has completed {@code expectedAttempts} whole-job resource
     * pre-applications for the target job that could not resource it.
     *
     * <p>{@link JobStatus#PENDING} is reported by the coordinator as soon as the job is in the
     * pending queue, before the scheduler evaluates its resources, so it cannot be used as the
     * acknowledgment of an admission attempt. The coordinator records a {@code
     * PendingJobDiagnostic} for the job once such an evaluation returned unsuccessfully, together
     * with the number of evaluated attempts in {@code PendingJobInfo#getCheckTimes()}; both are
     * only written by the scheduler thread that ran {@code preApplyResources} for this job, which
     * makes them per-target evidence that the boundary was actually reached.
     */
    private static void awaitAcknowledgedUnderCapacityAttempt(
            HazelcastInstanceImpl node,
            ClientJobProxy targetJob,
            long targetJobId,
            long holderJobId,
            int expectedAttempts) {
        Awaitility.await()
                .atMost(PENDING_ATTEMPT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.PENDING,
                                    targetJob.getJobStatus(),
                                    "A job that cannot resource every pipeline must stay PENDING");
                            Assertions.assertEquals(
                                    0,
                                    AdmissionProbe.writersOpened(PIPELINE_A_LABEL),
                                    "A pipeline whose sibling cannot be resourced must not start");
                            Assertions.assertEquals(
                                    0,
                                    AdmissionProbe.writersOpened(PIPELINE_B_LABEL),
                                    "A pipeline whose sibling cannot be resourced must not start");
                            Assertions.assertEquals(
                                    1,
                                    getCoordinatorService(node).getPendingJobCount(),
                                    "The target must be the single pending job");
                            Assertions.assertEquals(
                                    JobStatus.RUNNING,
                                    holderJobStatus(node, holderJobId),
                                    "Waiting for capacity must not disturb the holder");

                            PendingJobInfo pendingJobInfo =
                                    getCoordinatorService(node)
                                            .getPendingJobQueue()
                                            .getById(targetJobId);
                            Assertions.assertNotNull(
                                    pendingJobInfo,
                                    "The target must be the queued job whose attempts are acknowledged");
                            Assertions.assertTrue(
                                    pendingJobInfo.getCheckTimes() >= expectedAttempts,
                                    "The pending scheduler must have completed "
                                            + expectedAttempts
                                            + " resource pre-applies for the target, but it completed "
                                            + pendingJobInfo.getCheckTimes());

                            PendingJobDiagnostic diagnostic = pendingJobInfo.getLastSnapshot();
                            Assertions.assertNotNull(
                                    diagnostic,
                                    "An acknowledged attempt must leave the per-job diagnostic behind");
                            Assertions.assertEquals(
                                    targetJobId,
                                    diagnostic.getJobId(),
                                    "The acknowledged diagnostic must belong to the target job");
                            Assertions.assertTrue(
                                    diagnostic.getLackingTaskGroups() > 0,
                                    "The acknowledged pre-apply must have been unable to resource the whole job");
                            Assertions.assertTrue(
                                    diagnostic.getTotalTaskGroups()
                                            > FIXED_SLOT_NUM - SLOTS_PER_PIPELINE,
                                    "The acknowledged pre-apply must have asked for more task groups than the pool could offer while the holder ran, but it asked for "
                                            + diagnostic.getTotalTaskGroups());
                            Assertions.assertTrue(
                                    diagnostic.getBlockingJobIds().contains(holderJobId),
                                    "The acknowledged attempt must report the holder as the job that owns the missing capacity, but the blocking jobs were "
                                            + diagnostic.getBlockingJobIds());
                        });
    }

    /**
     * Requires that every slot the acknowledged attempt obtained is back in the fixed-slot pool.
     *
     * <p>The worker's live slot pool is read instead of the resource manager's registered copy: the
     * registered copy is refreshed by the worker heartbeat, so right after an attempt it can still
     * describe the pool as it was before that attempt, which is exactly the stale sample that would
     * let a grant that is never returned pass unnoticed. Reading the live pool after the
     * acknowledgment, and requiring it at its baseline, makes the release claim of that single
     * attempt.
     */
    private static void assertAttemptGrantsReturnedToPool(
            HazelcastInstanceImpl node,
            ClientJobProxy targetJob,
            long holderJobId,
            long maxHeap,
            long slotHeap,
            int attempt) {
        Awaitility.await()
                .atMost(SLOT_RELEASE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = liveWorkerProfile(node);
                            Assertions.assertEquals(
                                    FIXED_SLOT_NUM - SLOTS_PER_PIPELINE,
                                    profile.getUnassignedSlots().length,
                                    "Every slot obtained by acknowledged attempt "
                                            + attempt
                                            + " must be back in the fixed-slot pool");
                            Assertions.assertEquals(
                                    maxHeap - SLOTS_PER_PIPELINE * slotHeap,
                                    profile.getUnassignedResource().getHeapMemory().getBytes(),
                                    "The heap of the slots obtained by acknowledged attempt "
                                            + attempt
                                            + " must be back in the pool");
                            Assertions.assertEquals(
                                    SLOTS_PER_PIPELINE,
                                    profile.getAssignedSlots().length,
                                    "Only the holder may own slots while the target waits");
                            Assertions.assertTrue(
                                    Arrays.stream(profile.getAssignedSlots())
                                            .allMatch(
                                                    slot ->
                                                            slot != null
                                                                    && slot.getOwnerJobID()
                                                                            == holderJobId),
                                    "Only the holder may own slots while the target waits");
                            Assertions.assertEquals(
                                    0,
                                    AdmissionProbe.writersOpened(PIPELINE_A_LABEL),
                                    "A pipeline whose sibling cannot be resourced must not start");
                            Assertions.assertEquals(
                                    0,
                                    AdmissionProbe.writersOpened(PIPELINE_B_LABEL),
                                    "A pipeline whose sibling cannot be resourced must not start");
                            Assertions.assertEquals(
                                    JobStatus.PENDING,
                                    targetJob.getJobStatus(),
                                    "The target must still wait for capacity after a released attempt");
                        });
    }

    /** Reads the worker slot pool of this node without going through a heartbeat snapshot. */
    private static WorkerProfile liveWorkerProfile(HazelcastInstanceImpl node) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        WorkerProfile profile = server.getSlotService().getWorkerProfile();
        Assertions.assertNotNull(profile, "The worker slot service must report its pool");
        return profile;
    }
}
