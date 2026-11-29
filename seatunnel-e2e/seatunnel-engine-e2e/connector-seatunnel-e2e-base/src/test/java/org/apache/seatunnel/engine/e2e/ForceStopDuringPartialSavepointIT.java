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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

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
 * through the real client ({@code JobClient#cancelJob(jobId, true)}). Contract: the job must reach
 * {@code CANCELED} while the barrier is still parked, the savepoint request must settle as a
 * failure, the job must never become {@code SAVEPOINT_DONE}, the partial savepoint set must not be
 * restorable through the client restore path (and that restore must be rejected before any job is
 * submitted), and the fixed slots must be released for a replacement job.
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

    private SeaTunnelConfig config;

    private HazelcastInstanceImpl node;

    private SeaTunnelClient engineClient;

    private ClientJobProxy jobProxy;

    private ExecutorService savepointRequests;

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

        // Pipeline-1 stored its part of the savepoint; pipeline-2 has nothing in storage yet.
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1,
                                        storedSavepoints(jobId).size(),
                                        "pipeline-1 did not store its savepoint part"));
        CompletedCheckpoint storedPart = storedSavepoints(jobId).get(0);
        Assertions.assertEquals(
                1, storedPart.getPipelineId(), "the stored savepoint must belong to pipeline-1");
        Assertions.assertTrue(
                storedPart.getCheckpointType().isSavepoint(),
                "the stored checkpoint must be the savepoint, but was "
                        + storedPart.getCheckpointType());
        long savepointId = storedPart.getCheckpointId();
        log.info(
                "Holding pipeline-2 savepoint barrier {} of job {} while pipeline-1 already stored"
                        + " its part",
                savepointId,
                jobId);

        // Force stop the job from that partial window. The force RPC must not wait for the parked
        // barrier, and it must end the job as a cancellation, not as a completed savepoint.
        jobClient.cancelJob(jobId, true);
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> Assertions.assertEquals(JobStatus.CANCELED, jobProxy.getJobStatus()));

        // The savepoint request cannot be reported as successful: its pipeline-2 part never
        // existed.
        ExecutionException savepointFailure =
                Assertions.assertThrows(
                        ExecutionException.class,
                        () -> savepointRequest.get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                        "a force stop must fail the in-flight savepoint request, not report it as"
                                + " done");
        Assertions.assertNotNull(
                savepointFailure.getCause(),
                "the failed savepoint request must carry the engine failure cause");
        log.info(
                "Savepoint request failed as expected: {}", savepointFailure.getCause().toString());

        // Release the parked barrier. The job is already terminal, so a late acknowledgement must
        // neither revive it nor flip it to SAVEPOINT_DONE.
        heldPipeline.releaseHeldSnapshot();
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

        // The retained checkpoint data must expose at most the partial savepoint, never a complete
        // savepoint set for both pipelines.
        List<CompletedCheckpoint> retainedSavepoints = storedSavepoints(jobId);
        Assertions.assertEquals(
                1,
                retainedSavepoints.size(),
                "a half-done savepoint must stay a single stored part: "
                        + describeSavepoints(retainedSavepoints));
        Assertions.assertEquals(
                1,
                retainedSavepoints.get(0).getPipelineId(),
                "the retained part must still be pipeline-1's savepoint");
        Assertions.assertEquals(
                1,
                storedSavepointData(jobId).size(),
                "the savepoint restore selection must expose only the partial part");
        Assertions.assertTrue(
                storedSavepointData(jobId).stream().noneMatch(data -> data.getPipelineId() == 2),
                "pipeline-2 must not expose a savepoint that was never acknowledged");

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
                restoreMessage.contains("pipeline checkpoints must be equal"),
                "the restore must be rejected by the per-pipeline savepoint completeness check,"
                        + " but failed with: "
                        + restoreMessage);

        Assertions.assertEquals(
                JobStatus.CANCELED,
                jobProxy.getJobStatus(),
                "the rejected restore must not replace the terminal job");
        Assertions.assertNull(
                server().getCoordinatorService().getJobMaster(jobId),
                "the rejected restore must not allocate a job master for the terminal job id");
        Assertions.assertEquals(
                1,
                storedSavepoints(jobId).size(),
                "the rejected restore must not rewrite the retained savepoint parts");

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
