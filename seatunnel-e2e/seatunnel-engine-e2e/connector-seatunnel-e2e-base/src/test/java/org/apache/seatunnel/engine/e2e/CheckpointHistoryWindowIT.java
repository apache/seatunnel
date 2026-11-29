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
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * End-to-end guard for the bounded checkpoint history window that the Zeta checkpoint monitor keeps
 * per pipeline ({@code seatunnel.engine.checkpoint.monitor-history-size}).
 *
 * <p><b>Contract under test.</b> {@code CheckpointMonitorService} stores its state in the
 * cluster-wide checkpoint overview map, and every checkpoint event rewrites that whole entry. The
 * monitor therefore keeps a <i>per-pipeline</i> history bounded by {@code
 * PipelineCheckpointOverview#addHistory(entry, maxHistorySize)}: the newest entry is added at the
 * head, the oldest is dropped once the window is full, and the counters and {@code
 * latestCompleted}/{@code latestFailed}/{@code latestSavepoint} fields are kept outside that window
 * so they never regress when an entry is evicted. For a job with two pipelines the retained history
 * is {@code 2 * monitor-history-size}, and the aggregate {@code
 * CheckpointMonitorService#getRetainedHistoryCount()} reported to the engine's telemetry must
 * reflect exactly that number.
 *
 * <p>The test drives a real two-pipeline STREAMING job with a 300 ms checkpoint interval on an
 * in-process Zeta node configured with {@code monitor-history-size = 2}, waits until both pipelines
 * have completed more checkpoints than the window, and then requires that:
 *
 * <ol>
 *   <li>each pipeline's history never exceeds two entries while the job keeps checkpointing, and is
 *       always full once the window has rolled;
 *   <li>the two retained entries are the two newest completed checkpoints of that pipeline, newest
 *       first, both {@link CheckpointType#CHECKPOINT_TYPE} and {@link CheckpointStatus#COMPLETED};
 *   <li>{@code latestCompleted} still points at the newest checkpoint even though older entries
 *       were evicted, and the cumulative counters stay larger than the window, i.e. eviction trims
 *       the display history only;
 *   <li>the history/status filters read the same bounded window, and the per-pipeline windows do
 *       not share one bucket: the job-wide history is {@code 2 * window} entries, and so is the
 *       aggregate retained-history count;
 *   <li>the job stays {@link JobStatus#RUNNING} and the monitor keeps no checkpoint marked
 *       in-progress once a checkpoint completed, and it still cancels cleanly.
 * </ol>
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The window is the only thing that
 * bounds the checkpoint overview entry, and the documentation warns that every checkpoint event
 * rewrites the whole entry, so an unbounded history multiplies master CPU, network, backup traffic
 * and heap with the checkpoint count rather than with the number of jobs. Three independent pieces
 * have to agree for the bound to hold: the master must pass the configured {@code
 * monitor-history-size} into {@link CheckpointMonitorService} at startup, {@code addHistory} must
 * evict from the old end, and the aggregate listener-maintained counters must count entries rather
 * than jobs. A regression in any of them is silent: checkpoints keep completing and the job keeps
 * running, only the overview map grows without bound, or an operator sees another pipeline's
 * checkpoints replacing this pipeline's history, or the telemetry retained-history gauge reports 1
 * entry for a job that retains many.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code PipelineCheckpointOverviewTest}
 * calls {@code addHistory} directly on a fabricated object with a hand-picked window, so it cannot
 * catch the configuration plumbing or a live scheduler that writes more entries than the window.
 * {@code RestApiIT#testCheckpointOverviewAndHistoryApi} fabricates entries through the monitor
 * service and asserts the REST shape. The client-protocol history test only proves ordering and
 * filters on a live job with the default window of 32, which the job never fills. No existing test
 * configures a small {@code monitor-history-size}, lets a real job roll the window on more than one
 * pipeline, and then checks the retained entries and the aggregate count.
 *
 * <p>FakeSource is unbounded in STREAMING mode and the Console sinks discard every row, so this
 * test exercises only the engine's checkpoint scheduler and checkpoint monitor state; no transform,
 * SQL, connector or format behavior is involved.
 */
@Slf4j
public class CheckpointHistoryWindowIT {

    private static final String CONF_FILE =
            "checkpoint-history-window/stream_two_pipelines_to_console.conf";

    private static final String JOB_NAME = "CheckpointHistoryWindowIT";

    /**
     * The two pipelines of {@link #CONF_FILE}, in source declaration order: one per FakeSource ->
     * Console pair. Pipeline ids are assigned in that order by the pipeline generator.
     */
    private static final int[] PIPELINE_IDS = {1, 2};

    /** Mirrors {@code monitor-history-size} configured on the in-process node. */
    private static final int HISTORY_WINDOW = 2;

    /**
     * Both pipelines must have completed at least this many checkpoints before the window is
     * asserted, so the window has been rolled at least twice and the assertion cannot pass just
     * because the job is still filling its first entries.
     */
    private static final long MIN_COMPLETED_CHECKPOINTS = 4L;

    /** Fixed slot count of the single hybrid node; two pipelines with parallelism 1 fit easily. */
    private static final int SLOT_NUM = 12;

    private static final long STARTUP_TIMEOUT_SECONDS = 120L;
    private static final long STATE_TIMEOUT_SECONDS = 120L;

    /** How long the test keeps sampling the live window before the final assertions. */
    private static final int WINDOW_SAMPLES = 8;

    private static final long SAMPLE_INTERVAL_MILLIS = 100L;

    @Test
    public void testHistoryWindowIsBoundedPerPipeline() throws Exception {
        String clusterName = "CheckpointHistoryWindowIT_" + System.currentTimeMillis();
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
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
            // Read once by SeaTunnelServer when the checkpoint monitor service is created, so it
            // has to be set before the node starts.
            seaTunnelConfig
                    .getEngineConfig()
                    .getCheckpointConfig()
                    .setMonitorHistorySize(HISTORY_WINDOW);

            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            SeaTunnelServer server = node.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            CheckpointMonitorService checkpointMonitor = server.getCheckpointMonitorService();
            Common.setDeployMode(DeployMode.CLIENT);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(JOB_NAME);

            job =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), jobConfig, seaTunnelConfig)
                            .execute();
            final long jobId = job.getJobId();
            awaitJobStatus(job, JobStatus.RUNNING, STATE_TIMEOUT_SECONDS);

            // ---- Phase 1: wait until every pipeline has completed more checkpoints than the
            // window, i.e. the eviction path has really run at least twice per pipeline.
            Awaitility.await()
                    .atMost(STARTUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                CheckpointOverview overview =
                                        checkpointMonitor.getOverview(jobId).orElse(null);
                                Assertions.assertNotNull(
                                        overview,
                                        "the monitor must have an overview while the job runs");
                                Assertions.assertEquals(
                                        PIPELINE_IDS.length,
                                        overview.getPipelines().size(),
                                        "the fixture has exactly two pipelines: " + overview);
                                for (int pipelineId : PIPELINE_IDS) {
                                    PipelineCheckpointOverview pipeline =
                                            overview.getPipelines().get(pipelineId);
                                    Assertions.assertNotNull(
                                            pipeline,
                                            "missing overview for pipeline " + pipelineId);
                                    Assertions.assertNotNull(
                                            pipeline.getLatestCompleted(),
                                            "pipeline "
                                                    + pipelineId
                                                    + " has not completed a checkpoint yet");
                                    Assertions.assertTrue(
                                            pipeline.getLatestCompleted().getCheckpointId()
                                                    >= MIN_COMPLETED_CHECKPOINTS,
                                            "pipeline "
                                                    + pipelineId
                                                    + " must roll the window before it is asserted: "
                                                    + pipeline.getLatestCompleted());
                                }
                            });

            // ---- Phase 2: sample the live window. Once a window has rolled it stays full, so
            // every sample must observe exactly HISTORY_WINDOW entries and never more. This is
            // what catches a window that is ignored (grows without bound) as the job checkpoints.
            for (int sample = 0; sample < WINDOW_SAMPLES; sample++) {
                CheckpointOverview overview = requireOverview(checkpointMonitor, jobId);
                for (int pipelineId : PIPELINE_IDS) {
                    PipelineCheckpointOverview pipeline = requirePipeline(overview, pipelineId);
                    List<CheckpointHistoryEntry> history = new ArrayList<>(pipeline.getHistory());
                    Assertions.assertEquals(
                            HISTORY_WINDOW,
                            history.size(),
                            "the checkpoint history of pipeline "
                                    + pipelineId
                                    + " must stay bounded by monitor-history-size: "
                                    + describe(history));
                }
                Thread.sleep(SAMPLE_INTERVAL_MILLIS);
            }

            // ---- Phase 3: wait for an idle checkpoint boundary. A checkpoint is triggered every
            // 300 ms, so reading the overview at an arbitrary moment can legitimately observe one
            // checkpoint in progress; the idle state has to be polled for instead of assumed.
            Awaitility.await()
                    .atMost(30L, TimeUnit.SECONDS)
                    .pollInterval(50L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                CheckpointOverview snapshot =
                                        requireOverview(checkpointMonitor, jobId);
                                for (int pipelineId : PIPELINE_IDS) {
                                    PipelineCheckpointOverview pipeline =
                                            requirePipeline(snapshot, pipelineId);
                                    Assertions.assertEquals(
                                            0L,
                                            pipeline.getCounts().getInProgress(),
                                            "the in-progress counter must return to zero once a"
                                                    + " checkpoint completes: "
                                                    + pipeline.getCounts());
                                    Assertions.assertTrue(
                                            pipeline.getInProgress().isEmpty(),
                                            "the monitor must not keep completed checkpoints in"
                                                    + " progress: "
                                                    + pipeline.getInProgress());
                                }
                            });

            // ---- Phase 4: the retained entries are the newest ones, and the evicted ones are
            // really the oldest. Counters and latestCompleted live outside the window.
            CheckpointOverview overview = requireOverview(checkpointMonitor, jobId);
            for (int pipelineId : PIPELINE_IDS) {
                PipelineCheckpointOverview pipeline = requirePipeline(overview, pipelineId);
                List<CheckpointHistoryEntry> history = new ArrayList<>(pipeline.getHistory());
                Assertions.assertEquals(
                        HISTORY_WINDOW,
                        history.size(),
                        "the window must be full once it has rolled: " + describe(history));

                long latestId = pipeline.getLatestCompleted().getCheckpointId();
                Assertions.assertEquals(
                        latestId,
                        history.get(0).getCheckpointInfo().getCheckpointId(),
                        "the newest history entry must be the latest completed checkpoint: "
                                + describe(history));
                Assertions.assertEquals(
                        latestId - 1L,
                        history.get(1).getCheckpointInfo().getCheckpointId(),
                        "the previous completed checkpoint must still be retained next: "
                                + describe(history));

                for (CheckpointHistoryEntry entry : history) {
                    Assertions.assertEquals(
                            jobId,
                            entry.getJobId(),
                            "a history entry must belong to this job: " + entry);
                    Assertions.assertEquals(
                            pipelineId,
                            entry.getPipelineId(),
                            "a pipeline must not retain another pipeline's checkpoints: " + entry);
                    CheckpointInfo info = entry.getCheckpointInfo();
                    Assertions.assertEquals(
                            CheckpointStatus.COMPLETED,
                            info.getStatus(),
                            "a healthy run must only record completed checkpoints: " + info);
                    Assertions.assertEquals(
                            CheckpointType.CHECKPOINT_TYPE,
                            info.getCheckpointType(),
                            "periodic checkpoint entries must keep their type: " + info);
                }

                // Eviction must only trim the display window: the cumulative counters keep
                // counting, otherwise the overview would silently lose the job's checkpoint
                // totals once it runs longer than the window.
                Assertions.assertTrue(
                        pipeline.getCounts().getCompleted() >= MIN_COMPLETED_CHECKPOINTS,
                        "the completed counter must survive eviction: " + pipeline.getCounts());
                Assertions.assertTrue(
                        pipeline.getCounts().getCompleted() > HISTORY_WINDOW,
                        "the completed counter must not be capped by the window: "
                                + pipeline.getCounts());
                // The query filters must read the same bounded window, not a separate unbounded
                // copy of it.
                List<CheckpointHistoryEntry> limited =
                        checkpointMonitor.getHistory(
                                jobId, pipelineId, 1, CheckpointStatus.COMPLETED);
                Assertions.assertEquals(1, limited.size(), "limit must apply inside the window");
                Assertions.assertEquals(
                        latestId,
                        limited.get(0).getCheckpointInfo().getCheckpointId(),
                        "the history query must return the newest completed checkpoint first");
                Assertions.assertTrue(
                        checkpointMonitor
                                .getHistory(jobId, pipelineId, 100, CheckpointStatus.FAILED)
                                .isEmpty(),
                        "a healthy run must not report failed checkpoints");
            }

            // ---- Phase 5: the window is per pipeline, not one shared bucket for the job. A
            // shared window would retain only HISTORY_WINDOW entries for the whole job and evict
            // one pipeline's history while the other keeps checkpointing.
            Assertions.assertEquals(
                    PIPELINE_IDS.length * HISTORY_WINDOW,
                    checkpointMonitor.getHistory(jobId, null, 100, null).size(),
                    "the job-wide history must contain one bounded window per pipeline");
            Awaitility.await()
                    .atMost(30L, TimeUnit.SECONDS)
                    .pollInterval(100L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            (long) (PIPELINE_IDS.length * HISTORY_WINDOW),
                                            checkpointMonitor.getRetainedHistoryCount(),
                                            "the aggregate retained-history count must reflect the"
                                                    + " per-pipeline windows"));

            // Bookkeeping must not disturb scheduling: the job is still running and cleanly
            // cancellable.
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    job.getJobStatus(),
                    "the job must stay RUNNING while the history window rolls");
            job.cancelJob();
            awaitJobStatus(job, JobStatus.CANCELED, STATE_TIMEOUT_SECONDS);
        } finally {
            cancelQuietly(job);
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
        }
    }

    private static CheckpointOverview requireOverview(
            CheckpointMonitorService checkpointMonitor, long jobId) {
        return checkpointMonitor
                .getOverview(jobId)
                .orElseThrow(
                        () ->
                                new AssertionError(
                                        "the checkpoint monitor lost the overview of job "
                                                + jobId));
    }

    private static PipelineCheckpointOverview requirePipeline(
            CheckpointOverview overview, int pipelineId) {
        PipelineCheckpointOverview pipeline = overview.getPipelines().get(pipelineId);
        Assertions.assertNotNull(pipeline, "missing overview for pipeline " + pipelineId);
        return pipeline;
    }

    private static String describe(List<CheckpointHistoryEntry> history) {
        return history.stream()
                .map(
                        entry ->
                                entry.getCheckpointInfo().getCheckpointId()
                                        + "/"
                                        + entry.getCheckpointInfo().getStatus())
                .collect(Collectors.toList())
                .toString();
    }

    private static void awaitJobStatus(
            ClientJobProxy job, JobStatus expected, long timeoutSeconds) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobStatus actual = job.getJobStatus();
                            Assertions.assertEquals(
                                    expected,
                                    actual,
                                    "job status must reach " + expected + " but was " + actual);
                        });
    }

    private static void cancelQuietly(ClientJobProxy job) {
        if (job == null) {
            return;
        }
        try {
            job.cancelJob();
        } catch (Throwable ignored) {
            log.warn("Ignore failure while cancelling the test job during cleanup", ignored);
        }
    }
}
