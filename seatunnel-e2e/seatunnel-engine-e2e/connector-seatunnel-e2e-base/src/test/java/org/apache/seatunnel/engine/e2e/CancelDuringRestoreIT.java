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
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.restorecancel.RestoreParkSinkWriter;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.Comparator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Guards that a client cancel wins over a pipeline that is restoring savepoint state in place.
 *
 * <p><b>Contract under test.</b> After a client stop-with-savepoint, restoring that savepoint into
 * the same job id redeploys the pipeline and replays the savepoint state into a fresh sink writer
 * ({@code SinkWriter#restoreWriter}) before the tasks start consuming rows. A cancel issued while
 * that state replay is still in progress must (1) resolve the job to {@code CANCELED}, (2) never
 * leave the job {@code RUNNING} afterwards and never report a failure, (3) create no further sink
 * writer (no third deployment, and the restored writer must not be replaced by a fresh one), (4)
 * stop the pipeline for good, so the row counter is frozen once the job is {@code CANCELED}, and
 * (5) release the job master and every fixed slot.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The restore path is the only place
 * where a task is deployed and then spends real time inside user code before it produces anything.
 * The cancel path has to survive that window through bookkeeping that the restore path itself
 * rewrites: {@code SubPlan#reset()} clears {@code cancelRequested}, the retry path re-applies
 * resources and redeploys, and the pipeline moves {@code CREATED -> SCHEDULED -> DEPLOYING ->
 * RUNNING} under a monitor that the cancel also needs. A regression that lets the deployment win
 * (e.g. treating "all vertices are running" as {@code RUNNING} after a cancel, or clearing the
 * cancel flag after the request arrived) is invisible in the job status until it is too late: the
 * restored pipeline starts consuming rows again from a job the user cancelled, which is exactly the
 * replay-after-cancel the cancel semantics promise not to do.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SavepointRestoreIT}, {@code
 * MultiPipelineSavepointRestoreIT}, {@code ParallelSubtaskSavepointRestoreIT} and {@code
 * SavepointClusterRestartRestoreIT} all restore a savepoint and let it run. {@code
 * SavepointPreconditionRecoveryIT} cancels nothing; it rejects a savepoint before start. {@code
 * SplitClusterFaultToleranceIT#testStreamJobCancelResolvesWhenWorkerCrashesBeforeCancelAck} and the
 * worker-failure cancellation tests cancel a <em>writing</em> pipeline, and the deployment
 * cancellation test cancels the <em>first</em> deployment before any state is replayed. No E2E
 * cancels a job inside {@code restoreWriter} of an in-place savepoint restore.
 *
 * <p><b>Verification.</b> The test runs a real single-node Zeta cluster with a fixed-slot pool and
 * a stateful test sink, takes a real savepoint after two completed periodic checkpoints, arms the
 * sink's restore gate, restores the savepoint into the same job id, waits until the restored writer
 * is provably parked inside {@code restoreWriter} with the savepoint's row counter, and only then
 * issues the real client cancel from a test-owned thread. The gate is released only after the
 * server reported a cancellation state while the restored writer was still parked, so the
 * assertions below cannot be satisfied by a cancel that arrives after the restore completed.
 */
@Slf4j
public class CancelDuringRestoreIT {

    private static final String CONF_FILE = "restore-cancel/stream_fake_to_restore_park_sink.conf";

    /** The fixture produces exactly one pipeline, so its id is always 1. */
    private static final int PIPELINE_ID = 1;

    /** Fixed-slot pool of the single worker; a parallel-1 pipeline needs two of these slots. */
    private static final int POOL_SIZE = 4;

    /** Upper bound for cluster formation and every job-status transition. */
    private static final long STATE_TIMEOUT_SECONDS = 120L;

    /** Completed checkpoints required before the savepoint is taken. */
    private static final long REQUIRED_CHECKPOINTS = 2L;

    /**
     * Upper bound for the server to acknowledge the cancel while the restored writer is still
     * parked. Kept below the fixture's own 120s park limit, so the park cannot expire underneath
     * the wait.
     */
    private static final long CANCEL_ACK_TIMEOUT_SECONDS = 60L;

    /** Upper bound for a best-effort teardown cancel; it must not delay the shutdown below. */
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    @Test
    public void testCancelWinsOverSavepointRestoreInProgress() throws Exception {
        String testClusterName = "CancelDuringRestoreIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy restoredJob = null;
        // A client cancel joins a remote future that the test does not bound, so it runs on a
        // test-owned daemon executor: the test must stay in control while the request is in
        // flight.
        ExecutorService cancelExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "cancel-during-restore-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));

        try {
            RestoreParkSinkWriter.reset();

            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            Common.setDeployMode(DeployMode.CLIENT);
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();
            awaitWorkersRegistered(node, 1);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("cancel-during-restore");
            ClientJobProxy originalJob =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), jobConfig, seaTunnelConfig)
                            .execute();
            long jobId = originalJob.getJobId();
            awaitJobStatus(originalJob, JobStatus.RUNNING);

            // A real checkpoint must complete before the savepoint, so the savepoint carries real
            // writer state instead of an empty first snapshot.
            awaitCheckpoint(
                    jobClient,
                    jobId,
                    REQUIRED_CHECKPOINTS,
                    "periodic checkpoints before the savepoint");
            // The savepoint must carry real writer state, so wait until rows actually reached
            // the sink before stopping the job.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(50, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            RestoreParkSinkWriter.rowsWritten() > 0,
                                            "The sink has not received any row yet"));

            SeaTunnelClient finalEngineClient = engineClient;
            CompletableFuture<Void> savepoint =
                    CompletableFuture.runAsync(() -> finalEngineClient.savePointJob(jobId));
            savepoint.get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            awaitJobStatus(originalJob, JobStatus.SAVEPOINT_DONE);
            Assertions.assertFalse(
                    jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT).isEmpty(),
                    "The savepoint the restore is about must be stored");

            // Restore the savepoint into the same job id and park the restored writer inside
            // restoreWriter. The latch only opens after the engine has deployed the restored
            // pipeline and is replaying the savepoint state into the new writer.
            RestoreParkSinkWriter.armRestorePark();
            JobConfig restoreConfig = new JobConfig();
            restoreConfig.setName("cancel-during-restore-restored");
            restoredJob =
                    engineClient
                            .restoreExecutionContext(
                                    TestUtils.getResource(CONF_FILE),
                                    restoreConfig,
                                    seaTunnelConfig,
                                    jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId,
                    restoredJob.getJobId(),
                    "A savepoint restore must keep the source job id");

            Assertions.assertTrue(
                    RestoreParkSinkWriter.awaitRestoreParked(90, TimeUnit.SECONDS),
                    "The restored pipeline never entered SinkWriter#restoreWriter, so the cancel"
                            + " would not race a real state replay");
            Assertions.assertTrue(
                    RestoreParkSinkWriter.restoredRows() > 0,
                    "The restore must replay the savepoint's writer state, but the restored writer"
                            + " started with 0 rows");
            Assertions.assertEquals(
                    2,
                    RestoreParkSinkWriter.writerCreations(),
                    "The restore must have created exactly one restored writer");

            // The cancel is issued from a test-owned thread so the test keeps control while the
            // request is in flight. The gate is released only after the server acknowledged the
            // request while the restore was still parked: a fixed sleep could let the request be
            // issued after the restore finished, and a normal post-restore cancel would then
            // satisfy every assertion below without exercising the race.
            Future<?> cancel = cancelExecutor.submit(() -> jobClient.cancelJob(jobId));
            awaitCancelAcknowledged(restoredJob);
            RestoreParkSinkWriter.releasePark();
            cancel.get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // (1) The cancelled job resolves as CANCELED without a failure.
            awaitJobStatus(restoredJob, JobStatus.CANCELED);
            JobResult result = restoredJob.waitForJobCompleteV2();
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    result.getStatus(),
                    "A job cancelled during the restore must resolve as CANCELED, but the client"
                            + " got "
                            + result.getStatus());
            Assertions.assertNull(
                    result.getError(),
                    "A cancelled job must not carry a failure, but the client got "
                            + result.getError());

            // (2) The restored pipeline is gone for good: no third writer, no fresh deployment.
            Assertions.assertEquals(
                    2,
                    RestoreParkSinkWriter.writerCreations(),
                    "The cancelled job must not deploy the pipeline again, but "
                            + RestoreParkSinkWriter.writerCreations()
                            + " writers were created");

            // (3) The pipeline is stopped, not just labelled CANCELED: the row counter freezes.
            int rowsAtCanceled = RestoreParkSinkWriter.rowsWritten();
            Thread.sleep(1500L);
            Assertions.assertEquals(
                    rowsAtCanceled,
                    RestoreParkSinkWriter.rowsWritten(),
                    "The cancelled pipeline must stop writing rows");
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    restoredJob.getJobStatus(),
                    "CANCELED must stay the terminal job status");

            // (4) The job master and the fixed slots are released.
            awaitJobMasterReleased(node, jobId);
            awaitEmptyPool(node);
            Assertions.assertEquals(
                    "CANCELED",
                    jobClient.getJobStatus(jobId),
                    "The finished-job status must remain CANCELED");
        } finally {
            // A parked restored writer must be unblocked on every path: the cleanup cancel below
            // and the member shutdown would otherwise wait for it.
            RestoreParkSinkWriter.releasePark();
            // Abandon the in-flight cancel first so a stuck one cannot occupy the cleanup path.
            cancelExecutor.shutdownNow();
            cancelRestoredJobQuietly(restoredJob);
            closeClientQuietly(engineClient);
            shutdownNodeQuietly(node);
        }
    }

    /**
     * Waits until the server acknowledged the cancel request while the restored writer is still
     * parked inside {@code restoreWriter}.
     *
     * <p>The acknowledgement is the cancellation state itself: the job has left {@code RUNNING} for
     * {@code CANCELING} or {@code CANCELED} while the fixture gate is still closed, so the request
     * provably reached the coordinator during the restore and not after it. Both states are
     * accepted because this engine resolves a cancelled restore within a few tens of milliseconds,
     * which makes the intermediate {@code CANCELING} state too short to poll for reliably. The wait
     * is bounded and the park is re-checked on every poll, so a restore that finished first fails
     * here instead of passing on a post-restore cancel.
     */
    private static void awaitCancelAcknowledged(ClientJobProxy job) {
        Awaitility.await()
                .atMost(CANCEL_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(20, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    RestoreParkSinkWriter.isRestoreParked(),
                                    "The restored writer left restoreWriter before the cancel was"
                                            + " acknowledged, so the cancel did not race a real"
                                            + " state replay");
                            JobStatus status = job.getJobStatus();
                            Assertions.assertTrue(
                                    status == JobStatus.CANCELING || status == JobStatus.CANCELED,
                                    "Waiting for the cancel request to be acknowledged while the"
                                            + " restored writer is parked, but the job status is "
                                            + status);
                        });
    }

    /**
     * Best-effort cancel of the restored job on teardown, bounded so a stuck master cannot block
     * the client and member shutdown.
     *
     * <p>{@link ClientJobProxy#cancelJob()} joins its remote future without a test-controlled
     * timeout. It therefore runs on a test-owned daemon executor with a bounded wait, and on its
     * own executor, so a main cancel that is still blocked on the parked writer cannot delay it.
     */
    private static void cancelRestoredJobQuietly(ClientJobProxy restoredJob) {
        if (restoredJob == null) {
            return;
        }
        ExecutorService cleanupExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "cancel-during-restore-cleanup");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<?> cleanup = cleanupExecutor.submit(restoredJob::cancelJob);
            cleanup.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException timeout) {
            log.warn(
                    "Cancelling restored job {} did not acknowledge within {}s; continuing teardown",
                    restoredJob.getJobId(),
                    CANCEL_TIMEOUT_SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            log.warn(
                    "Interrupted while cancelling restored job {} during teardown",
                    restoredJob.getJobId(),
                    interrupted);
        } catch (Throwable cancelFailure) {
            log.warn(
                    "Could not cancel restored job {} during teardown",
                    restoredJob.getJobId(),
                    cancelFailure);
        } finally {
            // The remote join is not interruptible through Future.cancel alone, so the executor is
            // daemon-backed and abandoned after this bounded wait.
            cleanupExecutor.shutdownNow();
        }
    }

    /** Closes the engine client without letting a failure skip the member shutdown. */
    private static void closeClientQuietly(SeaTunnelClient engineClient) {
        if (engineClient == null) {
            return;
        }
        try {
            engineClient.close();
        } catch (Throwable closeFailure) {
            log.warn("Could not close the SeaTunnel client during teardown", closeFailure);
        }
    }

    /** Shuts the member down independently of the client shutdown. */
    private static void shutdownNodeQuietly(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            node.shutdown();
        } catch (Throwable shutdownFailure) {
            log.warn("Could not shut the test member down during teardown", shutdownFailure);
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Fixed slots make "the job owns two slots and must give them back" observable.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(POOL_SIZE);
        // WAIT keeps the restore admitted instead of failing it when capacity is momentarily
        // missing.
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        return seaTunnelConfig;
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "Unexpected job status for job " + job.getJobId()));
    }

    private static void awaitCheckpoint(
            JobClient jobClient, long jobId, long requiredId, String description) {
        AtomicReference<JobPipelineCheckpointData> latest = new AtomicReference<>();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobPipelineCheckpointData newest = newestCheckpoint(jobClient, jobId);
                            Assertions.assertNotNull(
                                    newest,
                                    "No checkpoint for " + description + " of job " + jobId);
                            Assertions.assertTrue(
                                    newest.getCheckpointId() >= requiredId,
                                    "Waiting for checkpoint id >= "
                                            + requiredId
                                            + " for "
                                            + description
                                            + ", but the latest is "
                                            + newest.getCheckpointId());
                            latest.set(newest);
                        });
    }

    private static void awaitJobMasterReleased(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        jobMaster(node, jobId),
                                        "A cancelled job must release its job master"));
    }

    /** Waits until the fixed-slot pool is fully unassigned again. */
    private static void awaitEmptyPool(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = liveWorkerProfile(node);
                            Assertions.assertEquals(
                                    0,
                                    profile.getAssignedSlots().length,
                                    "A cancelled job must release every fixed slot: "
                                            + profile.getAssignedSlots().length
                                            + " still assigned");
                            Assertions.assertEquals(
                                    POOL_SIZE,
                                    profile.getUnassignedSlots().length,
                                    "Every fixed slot must be back in the pool");
                            Assertions.assertEquals(
                                    profile.getProfile().getHeapMemory().getBytes(),
                                    profile.getUnassignedResource().getHeapMemory().getBytes(),
                                    "The pool must report its whole heap as unassigned again");
                        });
    }

    private static void awaitWorkersRegistered(HazelcastInstanceImpl node, int expectedWorkers) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            SeaTunnelServer server = seaTunnelServer(node);
                            Assertions.assertNotNull(
                                    server.getCoordinatorService(),
                                    "The coordinator service is not active yet");
                            Assertions.assertEquals(
                                    expectedWorkers,
                                    server.getCoordinatorService()
                                            .getResourceManager()
                                            .workerCount(Collections.emptyMap()),
                                    "Waiting for the worker to register its fixed slots");
                        });
    }

    private static JobPipelineCheckpointData newestCheckpoint(JobClient jobClient, long jobId) {
        return jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT).stream()
                .filter(data -> data.getPipelineId() == PIPELINE_ID)
                .max(Comparator.comparingLong(JobPipelineCheckpointData::getCheckpointId))
                .orElse(null);
    }

    private static JobMaster jobMaster(HazelcastInstanceImpl node, long jobId) {
        return seaTunnelServer(node).getCoordinatorService().getJobMaster(jobId);
    }

    private static WorkerProfile liveWorkerProfile(HazelcastInstanceImpl node) {
        SeaTunnelServer server = seaTunnelServer(node);
        Assertions.assertTrue(
                server.getSlotService() instanceof DefaultSlotService,
                "This test needs the default fixed-slot service, but got "
                        + server.getSlotService());
        return ((DefaultSlotService) server.getSlotService()).getWorkerProfile();
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }
}
