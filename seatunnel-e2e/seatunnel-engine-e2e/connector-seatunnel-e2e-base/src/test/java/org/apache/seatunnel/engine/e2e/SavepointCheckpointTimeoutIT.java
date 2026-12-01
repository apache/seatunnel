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
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCloseReason;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * End-to-end guard for the terminal behaviour of a stop-with-savepoint whose final checkpoint
 * barrier is never acknowledged before {@code checkpoint.timeout}.
 *
 * <p><b>Why this boundary matters.</b> A savepoint is a checkpoint whose barrier must be
 * acknowledged by every task before the coordinator can hand the state to the client. The
 * coordinator arms a timeout as soon as the barrier has been dispatched, and that timeout is the
 * only thing that can end the request when a sink parks before acknowledging (a sink flush that
 * never returns, a stuck downstream write, a whole task group that stops scheduling). Without it
 * the savepoint future never completes, the job stays in {@code DOING_SAVEPOINT}, its slots stay
 * occupied and no follow-up job can be admitted. The timeout path also has two subtle obligations
 * that are easy to regress without any test noticing:
 *
 * <ol>
 *   <li>the interrupted checkpoint must not be stored or reported as a savepoint, so a later
 *       "restore latest savepoint" cannot silently resume from a half-written state;
 *   <li>the job must leave {@code DOING_SAVEPOINT} through a deterministic terminal state and
 *       release the resources it holds, instead of being flipped back to {@code RUNNING} with a
 *       pipeline that already stopped, or staying wedged forever.
 * </ol>
 *
 * <p><b>Existing coverage.</b> {@code SavepointBusySourceBarrierIT} drives a savepoint whose
 * barrier is delayed by a busy source but eventually acknowledged, {@code
 * SavepointPreconditionRecoveryIT} covers a savepoint rejected before it starts, {@code
 * CheckpointCoordinatorFailoverIT} covers checkpoint and close-handshake failover, and the
 * periodic-checkpoint timeout path is covered by the pipeline-retry tests while the job keeps
 * running. None of them expires the <i>savepoint</i> checkpoint itself and then inspects what the
 * client, the checkpoint storage and the fixed slot pool observe.
 *
 * <p><b>How the timeout is made deterministic.</b> The fixture starts a normal streaming {@code
 * FakeSource -> InMemory} job whose periodic interval is one hour, so the savepoint under test is
 * the only checkpoint the job will ever take. The {@code InMemory} fixture's {@code
 * writer_sleep=true} option parks the sink inside {@code write()} forever, so the barrier queued
 * behind that record is never acknowledged; {@code checkpoint.timeout=2000} therefore expires while
 * the barrier is provably still unacknowledged. No transform, SQL, connector or format semantics
 * are involved: the source and sink are plain fixtures and every assertion is about the engine's
 * savepoint/checkpoint lifecycle.
 */
@Slf4j
public class SavepointCheckpointTimeoutIT {

    private static final String CONF_FILE =
            "savepoint-checkpoint-timeout/stream_fake_to_inmemory_savepoint_timeout.conf";

    private static final String CAPACITY_PROBE_CONF_FILE =
            "savepoint-checkpoint-timeout/stream_fake_to_console_capacity_probe.conf";

    /** The fixture has a single {@code FakeSource -> InMemory} pipeline, so its id is always 1. */
    private static final int PIPELINE_ID = 1;

    /** The configured checkpoint.timeout in the fixture file. */
    private static final long CHECKPOINT_TIMEOUT_MILLIS = 2000L;

    /**
     * Bound for the savepoint request. It is deliberately much larger than the engine timeout: a
     * healthy timeout path settles in a few seconds, while a lost timeout makes the request hang
     * until the verifier bound trips.
     */
    private static final long SAVEPOINT_REQUEST_TIMEOUT_SECONDS = 45L;

    /** Bound for the job to reach a terminal state and finish releasing its resources. */
    private static final long TERMINAL_TIMEOUT_SECONDS = 60L;

    /** Slot budget for the single in-JVM member; the job needs only a handful of slots. */
    private static final int SLOT_NUM = 10;

    /**
     * Deadline for a single teardown RPC. {@code ClientJobProxy#cancelJob} joins a master-bound
     * future and {@code ClientJobProxy#getJobStatus} invokes the master synchronously, so neither
     * returns on its own when the master stops answering -- exactly the situation the capacity
     * probe is meant to detect. Teardown must not inherit that unbounded wait.
     */
    private static final long TEARDOWN_CALL_TIMEOUT_SECONDS = 30L;

    @Test
    public void testSavepointCheckpointTimeoutFailsDeterministicallyWithoutPublishingState()
            throws Exception {
        String clusterName = "SavepointCheckpointTimeoutIT_" + System.currentTimeMillis();
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        ClientJobProxy probe = null;
        // Teardown joins master-bound futures (status read and cancellation), and the probe exists
        // precisely to detect a master that stopped answering. Run those RPCs on a test-owned
        // daemon executor and await each with a deadline, so a stuck master fails teardown instead
        // of stranding the test before the embedded member is shut down.
        ExecutorService teardownCalls = boundedClientCallExecutor();
        try {
            SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
            seaTunnelConfig
                    .getHazelcastConfig()
                    .setClusterName(TestUtils.getClusterName(clusterName));
            // The REST endpoint is irrelevant for this contract and would only contend for the
            // fixed port with other test classes.
            seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
            seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);

            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            SeaTunnelServer server = node.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            Common.setDeployMode(DeployMode.CLIENT);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            final SeaTunnelClient activeClient = engineClient;
            JobClient jobClient = engineClient.getJobClient();

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("SavepointCheckpointTimeoutIT");
            job =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), jobConfig, seaTunnelConfig)
                            .execute();
            final long jobId = job.getJobId();
            final ClientJobProxy runningJob = job;
            awaitJobStatus(job, JobStatus.RUNNING);

            // Wait until the savepoint precondition the coordinator actually checks is satisfied
            // and rows are flowing, so the request cannot be rejected by the unrelated
            // not-all-tasks-ready branch.
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        runningJob.getJobStatus(),
                                        "the fixture job must be RUNNING before the savepoint");
                                CheckpointCoordinator coordinator =
                                        getCheckpointCoordinator(server, jobId, PIPELINE_ID);
                                Assertions.assertNotNull(
                                        coordinator,
                                        "the pipeline checkpoint coordinator must be registered");
                                Assertions.assertTrue(
                                        isAllTaskReady(coordinator),
                                        "every task must have reported READY_START before the"
                                                + " savepoint is requested");
                                Assertions.assertTrue(
                                        activeClient
                                                        .getJobMetricsSummary(jobId)
                                                        .getSourceReadCount()
                                                > 0,
                                        "the source must be producing rows");
                            });

            // Fire the real client savepoint request on a worker thread so a hang cannot block the
            // test thread past the bound.
            CompletableFuture<Void> savepointRequest =
                    CompletableFuture.runAsync(() -> activeClient.savePointJob(jobId));

            ExecutionException savepointFailure =
                    Assertions.assertThrows(
                            ExecutionException.class,
                            () ->
                                    savepointRequest.get(
                                            SAVEPOINT_REQUEST_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                            "A savepoint whose checkpoint barrier is never acknowledged must fail"
                                    + " the request within checkpoint.timeout plus slack, not"
                                    + " hang in DOING_SAVEPOINT");
            String failureTrace = ExceptionUtils.getMessage(savepointFailure);
            Assertions.assertTrue(
                    failureTrace.contains(CheckpointCloseReason.CHECKPOINT_EXPIRED.message()),
                    "Expected the savepoint to fail because its checkpoint expired"
                            + " (checkpoint.timeout="
                            + CHECKPOINT_TIMEOUT_MILLIS
                            + " ms, sink writer parked forever), but the observed failure was: "
                            + failureTrace);

            // The job must leave DOING_SAVEPOINT through a terminal state. The expired final
            // checkpoint is an engine-side failure, so the job-level outcome must be FAILED (with
            // job.retry.times=0 the pipeline is not restored). Reporting FINISHED/SAVEPOINT_DONE
            // would mean the savepoint was accepted; staying RUNNING would mean a pipeline was
            // stopped behind a live job.
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JobStatus status = runningJob.getJobStatus();
                                Assertions.assertTrue(
                                        status.isEndState(),
                                        "the job must reach a terminal state after its savepoint"
                                                + " checkpoint timed out, but it is "
                                                + status);
                                Assertions.assertNotEquals(
                                        JobStatus.SAVEPOINT_DONE,
                                        status,
                                        "a timed-out savepoint must never be reported as"
                                                + " completed");
                                Assertions.assertNotEquals(
                                        JobStatus.RUNNING,
                                        status,
                                        "the job must not be reported RUNNING while its pipeline"
                                                + " was stopped by the expired savepoint");
                                Assertions.assertNotEquals(
                                        JobStatus.DOING_SAVEPOINT,
                                        status,
                                        "the job must not stay wedged in DOING_SAVEPOINT");
                            });
            JobStatus terminalStatus = job.getJobStatus();
            // Pin the observed terminal value. The checkpoint error path marks the pipeline as
            // failed, so the job aggregates to FAILED; a regression that treats the aborted
            // savepoint as a normal stop would surface here as CANCELED.
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    terminalStatus,
                    "a timed-out savepoint must end the job as FAILED");
            log.info("Savepoint timeout resolved job {} as {}", jobId, terminalStatus);

            // The terminal state must be stable: re-reading it after the parked sink task was
            // interrupted and reported its own failure must not flip the job out of FAILED, and the
            // job master must be gone.
            Assertions.assertEquals(
                    terminalStatus,
                    runningJob.getJobStatus(),
                    "the terminal state must not change when the interrupted sink task reports its"
                            + " own failure");
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNull(
                                            server.getCoordinatorService().getJobMaster(jobId),
                                            "the JobMaster must be released after the timed-out"
                                                    + " savepoint reached a terminal state"));

            // Every fixed slot owned by the stopped job must be back in the pool.
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            0,
                                            server.getSlotService()
                                                    .getWorkerProfile()
                                                    .getAssignedSlots()
                                                    .length,
                                            "a timed-out savepoint must not leak fixed slots"));

            // The JobMaster is already released, so this is a point-in-time read of what the
            // timeout published, taken after terminal cleanup has run. The fixture never
            // acknowledges the final barrier -- the sink parks inside write() until its task is
            // interrupted -- so a late acknowledgement arriving after the timeout is not part of
            // this stimulus, and these assertions do not claim to cover one: they only check that
            // the expired checkpoint was never stored as a savepoint or as a completed checkpoint.
            // The job ends FAILED and failed-job checkpoints are retained; the fixture also enables
            // checkpoint.retain-after-job-cancelled as belt-and-braces, so checkpoint storage is
            // not wiped by terminal cleanup and this is a real look at what was published.
            // The two storage reads are master-bound as well: give them the same test-local RPC
            // deadline as the rest of the fixture, so a stuck read fails with its own description
            // instead of a CI timeout.
            Assertions.assertTrue(
                    callWithinDeadline(
                                    teardownCalls,
                                    "stored savepoint read after JobMaster removal",
                                    TEARDOWN_CALL_TIMEOUT_SECONDS,
                                    () -> jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT))
                            .isEmpty(),
                    "a savepoint whose checkpoint expired must not be published as stored"
                            + " savepoint data");
            Assertions.assertTrue(
                    callWithinDeadline(
                                    teardownCalls,
                                    "completed checkpoint read after JobMaster removal",
                                    TEARDOWN_CALL_TIMEOUT_SECONDS,
                                    () ->
                                            jobClient.getCheckpointData(
                                                    jobId, RestoreMode.CHECKPOINT))
                            .isEmpty(),
                    "no completed checkpoint should exist: the periodic interval is one hour and"
                            + " the only checkpoint was the expired savepoint");

            // Prove the released capacity is usable again, not merely reported as free. The probe
            // runs with ScheduleStrategy.WAIT, so its admission is bounded by the same terminal
            // deadline as the rest of the test instead of blocking the reader forever.
            ClientJobProxy capacityProbe =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CAPACITY_PROBE_CONF_FILE),
                                    new JobConfig(),
                                    seaTunnelConfig)
                            .execute();
            probe = capacityProbe;
            long probeJobId = capacityProbe.getJobId();
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.FINISHED,
                                            capacityProbe.getJobStatus(),
                                            "a bounded job must be admitted and finish on the slots"
                                                    + " released by the timed-out savepoint (probe"
                                                    + " job "
                                                    + probeJobId
                                                    + ")"));
        } finally {
            // Every teardown step is independently guarded and bounded: a wedged master, a failing
            // client or a failing step must not skip the remaining steps, and no teardown exception
            // may mask an assertion that is already propagating out of the test body.
            final ClientJobProxy probeToCancel = probe;
            cleanupQuietly(
                    "cancel capacity probe job",
                    () -> cancelBestEffort(teardownCalls, probeToCancel));
            final ClientJobProxy jobToCancel = job;
            cleanupQuietly(
                    "cancel fixture job", () -> cancelBestEffort(teardownCalls, jobToCancel));
            final SeaTunnelClient clientToClose = engineClient;
            cleanupQuietly(
                    "close engine client",
                    () -> {
                        if (clientToClose != null) {
                            // Bounded as well: the member shutdown below must not depend on the
                            // client close returning.
                            callWithinDeadline(
                                    teardownCalls,
                                    "close of the engine client",
                                    TEARDOWN_CALL_TIMEOUT_SECONDS,
                                    () -> {
                                        clientToClose.close();
                                        return null;
                                    });
                        }
                    });
            final HazelcastInstanceImpl nodeToStop = node;
            cleanupQuietly(
                    "shut down embedded member",
                    () -> {
                        if (nodeToStop != null) {
                            nodeToStop.shutdown();
                        }
                    });
            cleanupQuietly("shut down bounded teardown executor", teardownCalls::shutdownNow);
        }
    }

    /**
     * Cancels a job with a deadline when it is not already terminal. Both the status read and the
     * cancellation are bounded, so a master that stopped answering cannot block teardown. A {@code
     * null} handle (a job that was never created) is a no-op.
     */
    private static void cancelBestEffort(ExecutorService teardownCalls, ClientJobProxy handle)
            throws Exception {
        if (handle == null) {
            return;
        }
        long jobId = handle.getJobId();
        JobStatus status =
                callWithinDeadline(
                        teardownCalls,
                        "status of job " + jobId,
                        TEARDOWN_CALL_TIMEOUT_SECONDS,
                        handle::getJobStatus);
        if (status.isEndState()) {
            return;
        }
        callWithinDeadline(
                teardownCalls,
                "cancellation of job " + jobId,
                TEARDOWN_CALL_TIMEOUT_SECONDS,
                () -> {
                    handle.cancelJob();
                    return null;
                });
    }

    /**
     * Creates the daemon executor used to bound master-bound client calls. Daemon threads cannot
     * prevent JVM exit if an invocation ignores interruption, and the test's finally block calls
     * {@link ExecutorService#shutdownNow()} so the pool is always released.
     */
    private static ExecutorService boundedClientCallExecutor() {
        return Executors.newCachedThreadPool(
                runnable -> {
                    Thread thread =
                            new Thread(runnable, "SavepointCheckpointTimeoutIT-client-call");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /**
     * Runs one client RPC on the bounded executor and fails once {@code timeoutSeconds} elapse.
     * {@code ClientJobProxy#cancelJob} joins a master-bound future and {@code
     * ClientJobProxy#getJobStatus} invokes the master synchronously, so neither returns on its own
     * when the master is stuck. Turning that into a bounded failure keeps teardown from hanging on
     * the same RPC the timeout path is supposed to detect.
     */
    private static <T> T callWithinDeadline(
            ExecutorService executor, String description, long timeoutSeconds, Callable<T> call)
            throws Exception {
        Future<T> future = executor.submit(call);
        try {
            return future.get(timeoutSeconds, TimeUnit.SECONDS);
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

    /**
     * Runs one teardown step. Failures are logged instead of thrown, so the remaining steps still
     * run and an assertion failure that is already propagating is preserved.
     */
    private static void cleanupQuietly(String description, Executable cleanup) {
        try {
            cleanup.execute();
        } catch (Throwable e) {
            log.warn("Teardown step '{}' failed; continuing with teardown", description, e);
        }
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expected) {
        Awaitility.await()
                .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        job.getJobStatus(),
                                        "waiting for the job to reach " + expected));
    }

    private static CheckpointCoordinator getCheckpointCoordinator(
            SeaTunnelServer server, long jobId, int pipelineId) {
        JobMaster jobMaster = server.getCoordinatorService().getJobMaster(jobId);
        if (jobMaster == null || jobMaster.getCheckpointManager() == null) {
            return null;
        }
        try {
            return jobMaster.getCheckpointManager().getCheckpointCoordinator(pipelineId);
        } catch (RuntimeException notYetRegistered) {
            return null;
        }
    }

    /**
     * Reads the private {@code isAllTaskReady} flag via reflection -- the exact precondition {@code
     * CheckpointCoordinator#startSavepoint()} checks -- since the class exposes no public accessor
     * for it.
     */
    private static boolean isAllTaskReady(CheckpointCoordinator coordinator) {
        Optional<Object> field = ReflectionUtils.getField(coordinator, "isAllTaskReady");
        Assertions.assertTrue(
                field.isPresent() && field.get() instanceof AtomicBoolean,
                "CheckpointCoordinator.isAllTaskReady field not found via reflection; it may have"
                        + " been renamed");
        return ((AtomicBoolean) field.get()).get();
    }
}
