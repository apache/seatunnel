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
import org.apache.seatunnel.engine.checkpoint.storage.api.AbstractCheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.savepoint.SavepointStorageConstants;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.partialsavepointstop.PartialSavepointStopGate;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * E2E guard for the terminal contract of a force stop that arrives while a multi-pipeline job is
 * only half-way through a savepoint.
 *
 * <p>{@code PhysicalPlan#stopJob()} has a dedicated {@code DOING_SAVEPOINT} branch: a pipeline that
 * already stored its savepoint and suspended is marked finished, while the remaining pipelines have
 * their checkpoint coordinator cancelled and are force-stopped. That branch exists because a
 * savepoint is a job-wide operation: as long as one pipeline has not stored its part, the job has
 * no usable savepoint, even though a sibling already published one into checkpoint storage.
 * Reporting the job as {@code SAVEPOINT_DONE} in that window, or leaving the partial savepoint
 * restorable, would hand operators a recovery point that is missing one pipeline's state.
 *
 * <p>The test keeps the window open deterministically: {@code checkpoint.interval} is far beyond
 * the test duration, so the only barrier either pipeline sees is the client savepoint. {@code
 * pipeline-1}'s sink acknowledges it, {@code pipeline-2}'s sink parks inside {@code
 * SinkWriter#snapshotState(long)} (and ignores interrupts), and the test then force-stops the job
 * through the real client ({@code JobClient#cancelJob(jobId, true)}) from a request task of its
 * own, bounded by a single deadline that ends before the barrier can leave its hold. Contract: the
 * job must reach {@code CANCELED} while the barrier is still parked, the savepoint request must
 * settle as a failure, the job must never become {@code SAVEPOINT_DONE}, the partial savepoint set
 * must not be restorable through the client restore path (and that restore must be rejected before
 * any job is submitted), and the fixed slots must be released for a replacement job.
 *
 * <p>Existing coverage stops short of this boundary. {@code CancelDuringSavepointIT} (open PR
 * #13456) cancels a single-pipeline job gracefully; {@code SavepointSnapshotFailureIT} (#13585)
 * fails a single-pipeline savepoint from the sink; {@code MultiPipelineSavepointRestoreIT} (#13720)
 * and {@code DuplicateSavepointIT} (#13739) only exercise savepoints that complete on every
 * pipeline; {@code SavepointAfterFinishedSiblingIT} (#13509) starts from a pipeline that finished
 * naturally, not from a savepoint barrier held on a sibling. No engine E2E force-stops a job after
 * one pipeline stored its savepoint and before another acknowledged the same savepoint operation.
 * The fixtures are two {@code FakeSource} pipelines and a test-only stateful sink; no transform,
 * SQL, connector or format behaviour is exercised.
 */
@Slf4j
public class ForceStopDuringPartialSavepointIT {

    private static final String TEMPLATE_CONF =
            "partial-savepoint-stop/two_pipelines_partial_savepoint_stop.conf";

    private static final String ACK_PIPELINE = "pipeline-1";

    private static final String HELD_PIPELINE = "pipeline-2";

    private static final long STATE_TIMEOUT_SECONDS = 120L;

    /**
     * Single bound of the force-stop window, counted from the savepoint trigger. The barrier of the
     * held pipeline cannot outlive the checkpoint timeout of the fixture (120s) and the gate leaves
     * its hold after {@link PartialSavepointStopGate#HOLD_SAFETY_TIMEOUT_SECONDS} seconds, so 90s
     * keeps a 30s margin to the tighter of the two while the barrier is still guaranteed parked.
     */
    private static final long FORCE_STOP_WINDOW_SECONDS = 90L;

    /** Bound of the request termination observed after the parked barrier has been released. */
    private static final long REQUEST_TERMINATION_TIMEOUT_SECONDS = 30L;

    private SeaTunnelConfig config;

    private HazelcastInstanceImpl node;

    private SeaTunnelClient engineClient;

    private ClientJobProxy jobProxy;

    private ExecutorService savepointRequests;

    /**
     * Owns the force-stop request. {@code savepointRequests} is a single thread already occupied by
     * {@code savePointJob}, and {@code JobClient#cancelJob} joins its RPC future, so the force call
     * must not be queued behind the savepoint nor run on the test thread.
     */
    private ExecutorService forceStopRequests;

    @BeforeEach
    public void startNode() {
        PartialSavepointStopGate.reset();
        config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName("ForceStopDuringPartialSavepointIT"));
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(4);
        node = SeaTunnelServerStarter.createHazelcastInstance(config);
        savepointRequests = Executors.newFixedThreadPool(1);
        forceStopRequests =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "partial-savepoint-force-stop");
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    @AfterEach
    public void stopNode() {
        try {
            for (String key : new String[] {ACK_PIPELINE, HELD_PIPELINE}) {
                PartialSavepointStopGate.window(key).releaseHeldSnapshot();
            }
        } catch (Exception e) {
            log.warn("Failed to release the partial savepoint gate during teardown", e);
        }
        try {
            if (jobProxy != null && jobProxy.getJobStatus() != null) {
                JobStatus status = jobProxy.getJobStatus();
                if (!status.isEndState()) {
                    jobProxy.cancelJob();
                }
            }
        } catch (Exception e) {
            log.warn("Failed to cancel the streaming job during teardown", e);
        }
        if (savepointRequests != null) {
            savepointRequests.shutdownNow();
        }
        if (forceStopRequests != null) {
            forceStopRequests.shutdownNow();
        }
        if (engineClient != null) {
            engineClient.close();
        }
        if (node != null) {
            node.shutdown();
        }
        PartialSavepointStopGate.reset();
    }

    @Test
    public void testForceStopDuringPartialSavepointEndsCanceledAndUnrestorable() throws Exception {
        String testCaseName = "testForceStopDuringPartialSavepointEndsCanceledAndUnrestorable";
        String gateKey = "partial-savepoint-stop-" + System.nanoTime();
        String confPath = createTestConf(testCaseName, gateKey);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(testCaseName);

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(node.getConfig().getClusterName());
        engineClient = new SeaTunnelClient(clientConfig);
        JobClient jobClient = engineClient.createJobClient();

        Common.setDeployMode(DeployMode.CLUSTER);
        ClientJobExecutionEnvironment jobExecutionEnvironment =
                engineClient.createExecutionContext(confPath, jobConfig, config);
        jobProxy = jobExecutionEnvironment.execute();
        long jobId = jobProxy.getJobId();

        PartialSavepointStopGate.Window ackPipeline = PartialSavepointStopGate.window(ACK_PIPELINE);
        PartialSavepointStopGate.Window heldPipeline =
                PartialSavepointStopGate.window(HELD_PIPELINE);

        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> Assertions.assertEquals(JobStatus.RUNNING, jobProxy.getJobStatus()));

        // Both pipelines must be live before the savepoint: the partial window only exists if one
        // pipeline really stored a savepoint while its sibling was still acknowledging nothing.
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    ackPipeline.rows() > 0, "pipeline-1 never produced rows");
                            Assertions.assertTrue(
                                    heldPipeline.rows() > 0, "pipeline-2 never produced rows");
                        });

        heldPipeline.armSnapshotHold();
        long savepointTriggeredAtNanos = System.nanoTime();
        Future<?> savepointRequest =
                savepointRequests.submit(() -> engineClient.savePointJob(jobId));

        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.DOING_SAVEPOINT, jobProxy.getJobStatus()));
        Assertions.assertTrue(
                heldPipeline.awaitHoldEntered(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                "the savepoint barrier never reached pipeline-2's snapshotState");
        Assertions.assertTrue(
                heldPipeline.isHolding(),
                "the savepoint barrier of pipeline-2 is not parked anymore");

        // Pipeline-1 writes its part into the savepoint staging attempt; the bundle itself is not
        // published until every pipeline acknowledges the savepoint.
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1,
                                        stagingPayloadFiles(jobId, 1).size(),
                                        "pipeline-1 did not stage its savepoint part"));
        String stagedPart = stagingPayloadFiles(jobId, 1).get(0).getName();
        log.info(
                "Holding pipeline-2 savepoint barrier of job {} while pipeline-1 already staged"
                        + " its part {}",
                jobId,
                stagedPart);

        // The storage wait above is the last point where the hold could expire unnoticed, so the
        // active held epoch is revalidated before the force stop is driven into the window.
        Assertions.assertTrue(
                heldPipeline.isHolding(),
                "the savepoint barrier of pipeline-2 is not parked anymore after pipeline-1 stored"
                        + " its part");
        Assertions.assertFalse(
                heldPipeline.isHoldReturned(),
                "the savepoint barrier of pipeline-2 already returned before the force stop");
        Assertions.assertEquals(
                1,
                heldPipeline.snapshotCalls(),
                "pipeline-2 must still be parked in its first savepoint barrier");

        // Force stop the job from that partial window. The force RPC must not wait for the parked
        // barrier, and it must end the job as a cancellation, not as a completed savepoint.
        // JobClient#cancelJob joins its RPC future without a timeout, so it is submitted on its own
        // executor: an inline call would leave the request and the observations below unbounded,
        // and a stuck request could keep the test from ever reaching its cleanup. One deadline
        // counted from the savepoint trigger bounds the request completion and the terminal-state
        // observation together, and it ends before the parked barrier can leave its hold.
        long forceStopDeadlineNanos =
                savepointTriggeredAtNanos + TimeUnit.SECONDS.toNanos(FORCE_STOP_WINDOW_SECONDS);
        Assertions.assertTrue(
                remainingNanos(forceStopDeadlineNanos) > 0L,
                "the force stop window of "
                        + FORCE_STOP_WINDOW_SECONDS
                        + "s was already consumed before the force request could be submitted");
        Future<?> forceStopRequest =
                forceStopRequests.submit(() -> jobClient.cancelJob(jobId, true));
        try {
            Awaitility.await()
                    .atMost(remainingNanos(forceStopDeadlineNanos), TimeUnit.NANOSECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .ignoreExceptions()
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED, jobProxy.getJobStatus()));
            try {
                forceStopRequest.get(remainingNanos(forceStopDeadlineNanos), TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                Assertions.fail(
                        "the force stop request did not complete inside the bounded savepoint"
                                + " window",
                        e);
            }
            Assertions.assertTrue(
                    heldPipeline.isHolding(),
                    "the force stop must complete while the savepoint barrier of pipeline-2 is"
                            + " still parked");

            // The savepoint request cannot be reported as successful: its pipeline-2 part never
            // existed.
            ExecutionException savepointFailure =
                    Assertions.assertThrows(
                            ExecutionException.class,
                            () -> savepointRequest.get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                            "a force stop must fail the in-flight savepoint request, not report it"
                                    + " as done");
            Assertions.assertNotNull(
                    savepointFailure.getCause(),
                    "the failed savepoint request must carry the engine failure cause");
            log.info(
                    "Savepoint request failed as expected: {}",
                    savepointFailure.getCause().toString());
            Assertions.assertTrue(
                    heldPipeline.isHolding(),
                    "the cancelled job and the failed savepoint must both be observed while the"
                            + " savepoint barrier of pipeline-2 is still parked");
        } finally {
            // Release the parked barrier first on every path, so a failed assertion above cannot
            // leave the sink thread parked, then observe the request termination on its own.
            heldPipeline.releaseHeldSnapshot();
            awaitRequestTermination(forceStopRequest);
        }

        // The job is already terminal, so a late acknowledgement must neither revive it nor flip it
        // to SAVEPOINT_DONE.
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(50, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        heldPipeline.isHoldReturned(),
                                        "the released savepoint snapshotState did not return"));
        Thread.sleep(2000L);
        Assertions.assertEquals(
                JobStatus.CANCELED, jobProxy.getJobStatus(), "a force stop must be terminal");
        Assertions.assertEquals(
                1,
                heldPipeline.snapshotCalls(),
                "the savepoint barrier of pipeline-2 must not be retried after the force stop");
        Assertions.assertEquals(
                1,
                ackPipeline.snapshotCalls(),
                "pipeline-1 must only see the one savepoint barrier");

        // A force stop aborts the staging attempt: no partial bundle may be published, and the
        // staged part must be cleaned up.
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        stagingPayloadFiles(jobId, 1).isEmpty(),
                                        "the aborted staging attempt must be cleaned up"));
        Assertions.assertTrue(
                storedSavepoints(jobId).isEmpty(),
                "a force stop must not publish a half-done savepoint bundle");
        Assertions.assertTrue(
                storedSavepointData(jobId).isEmpty(),
                "the savepoint restore selection must not expose a partial bundle");

        // A client savepoint restore of that job must be rejected before any job is submitted: the
        // pipeline count of the stored savepoint set does not match the job's pipelines.
        JobConfig restoreJobConfig = new JobConfig();
        restoreJobConfig.setName(testCaseName);
        ClientJobExecutionEnvironment restoreEnvironment =
                engineClient.restoreExecutionContext(confPath, restoreJobConfig, config, jobId);
        Exception restoreFailure =
                Assertions.assertThrows(
                        Exception.class,
                        restoreEnvironment::execute,
                        "restoring a half-done savepoint must be rejected");
        String restoreMessage = flattenMessages(restoreFailure);
        log.info("Savepoint restore rejected with: {}", restoreMessage);
        Assertions.assertTrue(
                restoreMessage.contains("No SAVEPOINT state found"),
                "the restore must be rejected because the aborted savepoint left no bundle,"
                        + " but failed with: "
                        + restoreMessage);

        Assertions.assertEquals(
                JobStatus.CANCELED,
                jobProxy.getJobStatus(),
                "the rejected restore must not replace the terminal job");
        Assertions.assertNull(
                server().getCoordinatorService().getJobMaster(jobId),
                "the rejected restore must not allocate a job master for the terminal job id");
        Assertions.assertTrue(
                storedSavepoints(jobId).isEmpty(),
                "the rejected restore must not publish a savepoint bundle");

        // The force stop must have released both pipelines' fixed slots: a replacement job with the
        // same two-pipeline footprint has to become RUNNING, then cancel to CANCELED.
        JobConfig replacementJobConfig = new JobConfig();
        replacementJobConfig.setName(testCaseName + "-replacement");
        ClientJobProxy replacement =
                engineClient
                        .createExecutionContext(confPath, replacementJobConfig, config)
                        .execute();
        try {
            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .ignoreExceptions()
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, replacement.getJobStatus()));
            replacement.cancelJob();
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .ignoreExceptions()
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED, replacement.getJobStatus()));
        } finally {
            try {
                if (replacement.getJobStatus() != null
                        && !replacement.getJobStatus().isEndState()) {
                    replacement.cancelJob();
                }
            } catch (Exception e) {
                log.warn("Failed to cancel the replacement job during cleanup", e);
            }
        }
    }

    /**
     * Remaining nanoseconds until the single force-stop deadline, never negative so that Awaitility
     * and {@link Future#get} fail immediately instead of arithmetically overflowing.
     */
    private static long remainingNanos(long deadlineNanos) {
        return Math.max(0L, deadlineNanos - System.nanoTime());
    }

    /**
     * Observes the termination of an owned request task without letting a stuck request hang the
     * test: the task is cancelled when it outlives the bounded wait. Called after the parked
     * barrier has been released, so the request normally terminates at once.
     */
    private static void awaitRequestTermination(Future<?> request) {
        try {
            request.get(REQUEST_TERMINATION_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            request.cancel(true);
            log.warn(
                    "The force stop request did not terminate within {}s and was cancelled",
                    REQUEST_TERMINATION_TIMEOUT_SECONDS);
        } catch (ExecutionException e) {
            log.info("The force stop request terminated with an error: {}", e.toString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            request.cancel(true);
        }
    }

    private String createTestConf(String testCaseName, String gateKey) throws Exception {
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put("dynamic_gate_key", gateKey);
        String targetConfigFilePath =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + testCaseName
                        + System.nanoTime()
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(TEMPLATE_CONF, valueMap, targetConfigFilePath);
        return targetConfigFilePath;
    }

    private SeaTunnelServer server() {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        Assertions.assertNotNull(server, "the SeaTunnel server service must be started");
        return server;
    }

    /**
     * Payload files of one pipeline in the staging attempt of a savepoint. A bundle is published
     * only when {@code _metadata.ser} is committed, so a partial savepoint is visible here and
     * never through {@link #storedSavepoints(long)}.
     */
    private List<File> stagingPayloadFiles(long jobId, int pipelineId) {
        CheckpointStorage checkpointStorage =
                server().getCheckpointService().getCheckpointStorage();
        if (!(checkpointStorage instanceof AbstractCheckpointStorage)) {
            return Collections.emptyList();
        }
        File stagingRoot =
                new File(
                        new File(
                                new File(
                                        ((AbstractCheckpointStorage) checkpointStorage)
                                                .getStorageParentDirectory(),
                                        SavepointStorageConstants.SAVEPOINT_ROOT_DIR),
                                String.valueOf(jobId)),
                        SavepointStorageConstants.STAGING_DIR);
        List<File> payloads = new ArrayList<>();
        collectStagingPayloads(payloads, stagingRoot, pipelineId + "-");
        return payloads;
    }

    private static void collectStagingPayloads(List<File> payloads, File dir, String prefix) {
        File[] children = dir.listFiles();
        if (children == null) {
            return;
        }
        for (File child : children) {
            if (child.isDirectory()) {
                collectStagingPayloads(payloads, child, prefix);
            } else if (child.getName().startsWith(prefix) && child.getName().endsWith(".ser")) {
                payloads.add(child);
            }
        }
    }

    private List<CompletedCheckpoint> storedSavepoints(long jobId) {
        return server().getCheckpointService()
                .getLatestCheckpointsForRestore(String.valueOf(jobId), RestoreMode.SAVEPOINT);
    }

    private List<org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData>
            storedSavepointData(long jobId) {
        return server().getCheckpointService()
                .getLatestCheckpointData(String.valueOf(jobId), RestoreMode.SAVEPOINT);
    }

    private static String describeSavepoints(List<CompletedCheckpoint> checkpoints) {
        StringBuilder builder = new StringBuilder("[");
        for (int i = 0; i < checkpoints.size(); i++) {
            if (i > 0) {
                builder.append(", ");
            }
            CompletedCheckpoint checkpoint = checkpoints.get(i);
            builder.append("pipeline=")
                    .append(checkpoint.getPipelineId())
                    .append(" id=")
                    .append(checkpoint.getCheckpointId())
                    .append(" type=")
                    .append(checkpoint.getCheckpointType());
        }
        return builder.append(']').toString();
    }

    private static String flattenMessages(Throwable throwable) {
        StringBuilder builder = new StringBuilder();
        Throwable current = throwable;
        while (current != null) {
            if (current.getMessage() != null) {
                builder.append(current.getMessage()).append(" | ");
            }
            current = current.getCause();
        }
        return builder.toString();
    }
}
