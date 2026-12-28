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
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.e2e.checkpointtimeout.CheckpointTimeoutHoldGate;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCloseReason;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * End-to-end guard for the cluster's {@code checkpoint.schema-change-timeout} on the checkpoint
 * that follows a schema change.
 *
 * <p><b>Why this boundary has regression risk.</b> A schema change is covered by two distinct
 * checkpoints. The checkpoint before the change protects the old schema; the checkpoint after the
 * change proves that the new schema and data are durable. The post-change barrier must wait for the
 * operator-configured {@code schema-change-timeout}, not the ordinary checkpoint timeout (and not
 * the 30-second default when the configured value is lower). A lost value changes only the
 * scheduler delay for that one checkpoint: a slow schema application then hangs until a much later
 * timeout, while a small configured timeout is ignored. This is observable only from a real
 * coordinator and pending barrier.
 *
 * <p><b>Scenario.</b> A one-pipeline streaming job runs against an in-process Zeta node with a 4s
 * schema-change timeout and a 12s ordinary checkpoint timeout. Its sink holds the second snapshot
 * on {@link CheckpointTimeoutHoldGate}; the first snapshot is the schema-change-before checkpoint
 * and is allowed to complete. The test triggers the schema-change-before and schema-change-after
 * checkpoints directly on the live coordinator, so no connector schema-evolution semantics are
 * tested. It requires the held checkpoint to fail with {@code CHECKPOINT_EXPIRED} before the 12s
 * ordinary timeout, then releases the sink, requires the job to restore and stay RUNNING, and
 * finally cancels the restored job.
 */
@Slf4j
public class SchemaChangeCheckpointTimeoutIT {

    private static final String TEMPLATE_FILE =
            "schema-change-checkpoint-timeout/stream_fake_to_hold_sink_template.conf";
    private static final String DYNAMIC_HOLD_KEY = "dynamic_hold_key";
    private static final String DYNAMIC_BLOCK_ON_SNAPSHOT = "dynamic_block_on_snapshot";

    /** The held snapshot is the second one: the first belongs to the before-change checkpoint. */
    private static final int HELD_SNAPSHOT = 2;

    private static final long SCHEMA_CHANGE_TIMEOUT_MILLIS = 4000L;
    private static final long ORDINARY_TIMEOUT_MILLIS = 12000L;
    /**
     * The observation window must stay inside the discriminating gap between the two configured
     * timeouts ({@value #ORDINARY_TIMEOUT_MILLIS} - {@value #SCHEMA_CHANGE_TIMEOUT_MILLIS} = 8000
     * ms): the coordinator-clock comparison of the expiry is only meaningful while the observer
     * cannot lag past the ordinary timeout that the test rejects.
     */
    private static final long TIMEOUT_OBSERVATION_MILLIS = 8000L;

    private static final long CLOCK_SLACK_MILLIS = 2000L;
    private static final long STARTUP_TIMEOUT_SECONDS = 120L;
    private static final long RESTORE_TIMEOUT_SECONDS = 120L;
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    @Test
    public void testSchemaChangeAfterCheckpointUsesConfiguredTimeout() throws Exception {
        String testCaseName = "SchemaChangeCheckpointTimeoutIT";
        String clusterName = testCaseName + "_" + System.nanoTime();
        String holdKey = testCaseName + "_" + System.nanoTime();

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        String jobConfigPath = null;
        CheckpointTimeoutHoldGate.arm(holdKey);
        try {
            SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(clusterName);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
            engineClient = new SeaTunnelClient(clientConfig);

            jobConfigPath = renderJobConfig(testCaseName, holdKey);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            job =
                    engineClient
                            .createExecutionContext(jobConfigPath, jobConfig, seaTunnelConfig)
                            .execute();
            final ClientJobProxy runningJob = job;
            long jobId = runningJob.getJobId();

            awaitJobStatus(runningJob, JobStatus.RUNNING);
            HazelcastInstanceImpl master = node;
            JobMaster jobMaster = awaitJobMaster(master, jobId);
            Assertions.assertEquals(1, jobMaster.getPhysicalPlan().getPipelineList().size());
            SubPlan pipeline = jobMaster.getPhysicalPlan().getPipelineList().get(0);
            int pipelineId = pipeline.getPipelineId();
            CheckpointCoordinator coordinator =
                    jobMaster.getCheckpointManager().getCheckpointCoordinator(pipelineId);

            // First checkpoint: schema-change-before. Its snapshot is acknowledged normally,
            // otherwise the after checkpoint cannot be armed by the coordinator.
            invokeCheckpointSchedule(coordinator, "scheduleSchemaChangeBeforeCheckpoint");
            Awaitility.await()
                    .atMost(STARTUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                PipelineCheckpointOverview overview =
                                        pipelineOverview(master, jobId, pipelineId);
                                Assertions.assertNotNull(
                                        overview, "The checkpoint overview is not available");
                                Assertions.assertEquals(
                                        HELD_SNAPSHOT - 1,
                                        CheckpointTimeoutHoldGate.snapshotCount(holdKey),
                                        "Only the before-change snapshot may run before the after"
                                                + " checkpoint is armed");
                                Assertions.assertTrue(
                                        overview.getCounts().getCompleted() >= 1,
                                        "The schema-change-before checkpoint did not complete: "
                                                + overview);
                                Assertions.assertNotNull(overview.getLatestCompleted());
                                Assertions.assertTrue(overview.getInProgress().isEmpty());
                            });
            long beforeCheckpointId =
                    pipelineOverview(master, jobId, pipelineId)
                            .getLatestCompleted()
                            .getCheckpointId();

            // Second checkpoint: schema-change-after. The sink parks in its snapshot, so the
            // coordinator's timeout for this checkpoint is the only way it can become terminal.
            long armedAtMillis = System.currentTimeMillis();
            invokeCheckpointSchedule(coordinator, "scheduleSchemaChangeAfterCheckpoint");
            CheckpointTimeoutHoldGate.awaitHeld(holdKey, STARTUP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            long heldCheckpointId = CheckpointTimeoutHoldGate.heldCheckpointId(holdKey);
            Assertions.assertTrue(
                    heldCheckpointId > beforeCheckpointId,
                    "The after-change checkpoint must be newer than the before-change one, but "
                            + heldCheckpointId
                            + " <= "
                            + beforeCheckpointId);

            AtomicLong expiredTriggerTimestamp = new AtomicLong(Long.MAX_VALUE);
            AtomicLong expiredAtTimestamp = new AtomicLong(Long.MAX_VALUE);
            Awaitility.await()
                    .atMost(TIMEOUT_OBSERVATION_MILLIS, TimeUnit.MILLISECONDS)
                    .pollInterval(200L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        CheckpointTimeoutHoldGate.isHolding(holdKey),
                                        "The sink left the held snapshot before the timeout was"
                                                + " observed");
                                PipelineCheckpointOverview overview =
                                        pipelineOverview(master, jobId, pipelineId);
                                Assertions.assertNotNull(overview);
                                CheckpointInfo latestFailed = overview.getLatestFailed();
                                Assertions.assertNotNull(
                                        latestFailed,
                                        "The after-change checkpoint never timed out; the"
                                                + " configured schema-change timeout was not"
                                                + " applied");
                                Assertions.assertEquals(
                                        heldCheckpointId, latestFailed.getCheckpointId());
                                Assertions.assertNotNull(latestFailed.getFailureReason());
                                Assertions.assertTrue(
                                        latestFailed
                                                .getFailureReason()
                                                .contains(
                                                        CheckpointCloseReason.CHECKPOINT_EXPIRED
                                                                .message()),
                                        "Expected CHECKPOINT_EXPIRED, but got: "
                                                + latestFailed.getFailureReason());
                                expiredTriggerTimestamp.set(latestFailed.getTriggerTimestamp());
                                expiredAtTimestamp.set(latestFailed.getCompletedTimestamp());
                            });
            Assertions.assertTrue(
                    expiredTriggerTimestamp.get() < Long.MAX_VALUE,
                    "The failed checkpoint did not report its coordinator trigger timestamp");
            Assertions.assertTrue(
                    expiredAtTimestamp.get() < Long.MAX_VALUE,
                    "The failed checkpoint did not report the monitor-side expiry timestamp");
            // Measure the expiry from the two monitor-side timestamps of the event itself:
            // trigger and failure. A delayed observer only delays when it learns about the
            // expiry, it can no longer make a correct 4-second expiry look later than the
            // 12-second ordinary timeout (PR #14369 review issue 1).
            long coordinatorElapsedMillis =
                    expiredAtTimestamp.get() - expiredTriggerTimestamp.get();
            Assertions.assertTrue(
                    expiredTriggerTimestamp.get() >= armedAtMillis - CLOCK_SLACK_MILLIS,
                    "The reported trigger timestamp predates the checkpoint this test armed: "
                            + expiredTriggerTimestamp.get()
                            + " < "
                            + armedAtMillis);
            Assertions.assertTrue(
                    coordinatorElapsedMillis >= SCHEMA_CHANGE_TIMEOUT_MILLIS - CLOCK_SLACK_MILLIS,
                    "The schema-change checkpoint expired earlier than configured: "
                            + coordinatorElapsedMillis
                            + " ms after the coordinator triggered it");
            Assertions.assertTrue(
                    coordinatorElapsedMillis < ORDINARY_TIMEOUT_MILLIS,
                    "The after-change checkpoint must use the schema-change timeout ("
                            + SCHEMA_CHANGE_TIMEOUT_MILLIS
                            + " ms), not the ordinary timeout ("
                            + ORDINARY_TIMEOUT_MILLIS
                            + " ms): the failure was observed "
                            + coordinatorElapsedMillis
                            + " ms after the coordinator triggered the checkpoint");

            // Let the held snapshot finish so the pipeline can restore from the durable before
            // checkpoint. A timeout must not fail the streaming job.
            CheckpointTimeoutHoldGate.release(holdKey);
            Awaitility.await()
                    .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, runningJob.getJobStatus());
                                Assertions.assertTrue(
                                        pipeline.getPipelineRestoreNum() >= 1,
                                        "The timed-out pipeline did not restore, restoreNum="
                                                + pipeline.getPipelineRestoreNum());
                                PipelineCheckpointOverview overview =
                                        pipelineOverview(master, jobId, pipelineId);
                                Assertions.assertNotNull(overview);
                                Assertions.assertTrue(
                                        overview.getCounts().getRestored() >= 1,
                                        "The checkpoint monitor did not book a restored pipeline: "
                                                + overview);
                            });

            runningJob.cancelJob();
            Awaitility.await()
                    .atMost(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED, runningJob.getJobStatus()));
            log.warn(
                    "Schema-change-after checkpoint {} expired after {} ms and the pipeline"
                            + " restored; the job canceled cleanly",
                    heldCheckpointId,
                    coordinatorElapsedMillis);
        } finally {
            CheckpointTimeoutHoldGate.clear(holdKey);
            if (jobConfigPath != null) {
                new File(jobConfigPath).delete();
            }
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String clusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(TestUtils.getClusterName(clusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(12);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        // These are cluster defaults that JobMaster copies into the job's checkpoint config.
        // Keeping the ordinary timeout larger than the schema-change timeout makes the choice
        // of value observable from the pending barrier.
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .setCheckpointTimeout(ORDINARY_TIMEOUT_MILLIS);
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .setSchemaChangeCheckpointTimeout(SCHEMA_CHANGE_TIMEOUT_MILLIS);
        return seaTunnelConfig;
    }

    private static String renderJobConfig(String testCaseName, String holdKey) throws Exception {
        Map<String, String> values = new HashMap<>();
        values.put(DYNAMIC_HOLD_KEY, holdKey);
        values.put(DYNAMIC_BLOCK_ON_SNAPSHOT, String.valueOf(HELD_SNAPSHOT));
        String path =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + testCaseName
                        + "_"
                        + System.nanoTime()
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(TEMPLATE_FILE, values, path);
        return path;
    }

    private static void invokeCheckpointSchedule(
            CheckpointCoordinator coordinator, String methodName) throws Exception {
        Method method = CheckpointCoordinator.class.getDeclaredMethod(methodName);
        method.setAccessible(true);
        method.invoke(coordinator);
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expected)
            throws InterruptedException {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        job.getJobStatus(),
                                        "Waiting for job status " + expected));
    }

    private static JobMaster awaitJobMaster(HazelcastInstanceImpl master, long jobId)
            throws InterruptedException {
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .until(() -> getJobMaster(master, jobId) != null);
        return getJobMaster(master, jobId);
    }

    private static JobMaster getJobMaster(HazelcastInstanceImpl master, long jobId) {
        SeaTunnelServer server =
                master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService() == null
                ? null
                : server.getCoordinatorService().getJobMaster(jobId);
    }

    private static PipelineCheckpointOverview pipelineOverview(
            HazelcastInstanceImpl master, long jobId, int pipelineId) {
        SeaTunnelServer server =
                master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        CheckpointOverview overview =
                server.getCheckpointMonitorService().getOverview(jobId).orElse(null);
        return overview == null ? null : overview.getPipelines().get(pipelineId);
    }
}
