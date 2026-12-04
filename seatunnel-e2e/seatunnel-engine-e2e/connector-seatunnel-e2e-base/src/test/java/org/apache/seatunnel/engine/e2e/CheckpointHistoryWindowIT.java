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
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.nio.file.Path;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
 *   <li>the history/status filters read the same bounded window and stay consistent with the live
 *       state even while checkpoints keep completing, and the per-pipeline windows do not share one
 *       bucket: the job-wide history is {@code 2 * window} entries, and so is the aggregate
 *       retained-history count;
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

    /** Deadline for the synchronous cancel request in cleanup, so teardown cannot hang on it. */
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    /** How long the test keeps sampling the live window before the final assertions. */
    private static final int WINDOW_SAMPLES = 8;

    private static final long SAMPLE_INTERVAL_MILLIS = 100L;

    @TempDir Path storeDirectory;

    @ParameterizedTest
    @ValueSource(strings = {"hazelcast", "rocksdb"})
    public void testHistoryWindowIsBoundedPerPipeline(String backend) throws Exception {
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
            seaTunnelConfig.getEngineConfig().setStoreBackend(backend);
            seaTunnelConfig.getEngineConfig().setRocksdbDir(storeDirectory.toString());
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
            // really the oldest. Counters and latestCompleted live outside the window. Everything
            // compared in this phase comes from one overview snapshot, so it is internally
            // consistent even though the 300 ms scheduler keeps advancing the shared state.
            CheckpointOverview overview = requireOverview(checkpointMonitor, jobId);
            Map<Integer, Long> snapshotLatest = new HashMap<>();
            for (int pipelineId : PIPELINE_IDS) {
                PipelineCheckpointOverview pipeline = requirePipeline(overview, pipelineId);
                List<CheckpointHistoryEntry> history = new ArrayList<>(pipeline.getHistory());
                Assertions.assertEquals(
                        HISTORY_WINDOW,
                        history.size(),
                        "the window must be full once it has rolled: " + describe(history));

                long latestId = pipeline.getLatestCompleted().getCheckpointId();
                snapshotLatest.put(pipelineId, latestId);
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
                // The FAILED filter checked below only sees the bounded window, so an earlier
                // failure would already have been evicted from it. The cumulative counter is the
                // only state that still knows about it, and it is what pins the healthy-run
                // premise of that filter.
                Assertions.assertEquals(
                        0L,
                        pipeline.getCounts().getFailed(),
                        "a healthy run must not count failed checkpoints: " + pipeline.getCounts());
            }

            // ---- Phase 5: the history query reads the store independently of the overview
            // snapshot above, and the scheduler keeps running, so a checkpoint that completes
            // between the two reads legitimately makes the query newer than the snapshot. Each
            // query is therefore validated on its own, and the version it reports is bracketed by
            // a snapshot read before and one read after it instead of being forced back to the
            // older value.
            for (int pipelineId : PIPELINE_IDS) {
                long snapshotId = snapshotLatest.get(pipelineId);

                List<CheckpointHistoryEntry> limited =
                        checkpointMonitor.getHistory(
                                jobId, pipelineId, 1, CheckpointStatus.COMPLETED);
                Assertions.assertEquals(1, limited.size(), "limit must apply inside the window");
                assertQueryEntry(jobId, pipelineId, limited.get(0), CheckpointStatus.COMPLETED);
                long newestId = limited.get(0).getCheckpointInfo().getCheckpointId();
                Assertions.assertTrue(
                        newestId >= snapshotId,
                        "the history query must not return a version older than the overview"
                                + " snapshot read before it: "
                                + newestId
                                + " < "
                                + snapshotId);

                // The limit is applied to the bounded window in newest-first order, not to an
                // arbitrary or oldest-first slice of it.
                List<CheckpointHistoryEntry> retained =
                        checkpointMonitor.getHistory(
                                jobId, pipelineId, 100, CheckpointStatus.COMPLETED);
                Assertions.assertEquals(
                        HISTORY_WINDOW,
                        retained.size(),
                        "the completed filter must read the bounded window: " + describe(retained));
                for (CheckpointHistoryEntry entry : retained) {
                    assertQueryEntry(jobId, pipelineId, entry, CheckpointStatus.COMPLETED);
                }
                for (int index = 1; index < retained.size(); index++) {
                    Assertions.assertTrue(
                            retained.get(index - 1).getCheckpointInfo().getCheckpointId()
                                    > retained.get(index).getCheckpointInfo().getCheckpointId(),
                            "the history query must return the newest checkpoint first: "
                                    + describe(retained));
                }
                Assertions.assertTrue(
                        checkpointMonitor
                                .getHistory(jobId, pipelineId, 100, CheckpointStatus.FAILED)
                                .isEmpty(),
                        "a healthy run must not report failed checkpoints in the retained window");

                // Bound the version from above with a snapshot taken after the queries: it can
                // only be newer than the query. Together with the lower bound above this pins the
                // exact latest checkpoint whenever no checkpoint completed between the two
                // snapshots, without ever requiring a frozen engine.
                long afterId =
                        requirePipeline(requireOverview(checkpointMonitor, jobId), pipelineId)
                                .getLatestCompleted()
                                .getCheckpointId();
                Assertions.assertTrue(
                        newestId <= afterId,
                        "the history query must not return a version newer than the overview"
                                + " snapshot read after it: "
                                + newestId
                                + " > "
                                + afterId);
            }

            // ---- Phase 6: a checkpoint completing between the snapshot and the query is the case
            // that would previously fail. Advance both pipelines on purpose and re-validate the
            // query: it must follow the newer version instead of being pinned to the snapshot.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                CheckpointOverview advanced =
                                        requireOverview(checkpointMonitor, jobId);
                                for (int pipelineId : PIPELINE_IDS) {
                                    long advancedId =
                                            requirePipeline(advanced, pipelineId)
                                                    .getLatestCompleted()
                                                    .getCheckpointId();
                                    Assertions.assertTrue(
                                            advancedId > snapshotLatest.get(pipelineId),
                                            "pipeline "
                                                    + pipelineId
                                                    + " must complete at least one checkpoint after"
                                                    + " the snapshot, but stayed at "
                                                    + snapshotLatest.get(pipelineId));
                                }
                            });

            for (int pipelineId : PIPELINE_IDS) {
                long beforeQueryId =
                        requirePipeline(requireOverview(checkpointMonitor, jobId), pipelineId)
                                .getLatestCompleted()
                                .getCheckpointId();
                List<CheckpointHistoryEntry> afterAdvance =
                        checkpointMonitor.getHistory(
                                jobId, pipelineId, 1, CheckpointStatus.COMPLETED);
                Assertions.assertEquals(
                        1, afterAdvance.size(), "limit must apply after a checkpoint advance");
                assertQueryEntry(
                        jobId, pipelineId, afterAdvance.get(0), CheckpointStatus.COMPLETED);
                long queriedId = afterAdvance.get(0).getCheckpointInfo().getCheckpointId();
                long afterQueryId =
                        requirePipeline(requireOverview(checkpointMonitor, jobId), pipelineId)
                                .getLatestCompleted()
                                .getCheckpointId();
                Assertions.assertTrue(
                        queriedId >= beforeQueryId && queriedId <= afterQueryId,
                        "the history query must stay inside the versions observed around it: ["
                                + beforeQueryId
                                + ", "
                                + afterQueryId
                                + "] but returned "
                                + queriedId);
                Assertions.assertTrue(
                        queriedId > snapshotLatest.get(pipelineId),
                        "a legitimate checkpoint advance must not fail the query: "
                                + queriedId
                                + " must be newer than the pinned snapshot "
                                + snapshotLatest.get(pipelineId));
            }

            // ---- Phase 7: the window is per pipeline, not one shared bucket for the job. A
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
            // Each cleanup step is independently owned and best effort: a hanging cancel request
            // or a failing client close must not skip the member shutdown below.
            cancelQuietly(job);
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

    private static void assertQueryEntry(
            long jobId, int pipelineId, CheckpointHistoryEntry entry, CheckpointStatus status) {
        Assertions.assertEquals(
                jobId,
                entry.getJobId(),
                "a history query must only return this job's entries: " + entry);
        Assertions.assertEquals(
                pipelineId,
                entry.getPipelineId(),
                "a history query filtered by pipeline must only return that pipeline's entries: "
                        + entry);
        Assertions.assertEquals(
                status,
                entry.getCheckpointInfo().getStatus(),
                "a history query filtered by status must only return entries in that status: "
                        + entry);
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
        // cancelJob() joins a cluster future without a client-side deadline, so the request is
        // observed on a test-owned daemon thread with a bounded wait instead of blocking teardown.
        ExecutorService canceller =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, "checkpoint-history-window-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<?> cancellation = canceller.submit(job::cancelJob);
            try {
                cancellation.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException timeout) {
                cancellation.cancel(true);
                log.warn(
                        "The cancel request of the test job did not return within {} s, continuing"
                                + " with the remaining cleanup",
                        CANCEL_TIMEOUT_SECONDS);
            } catch (ExecutionException failure) {
                log.warn(
                        "Ignore failure while cancelling the test job during cleanup",
                        failure.getCause());
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while cancelling the test job during cleanup", interrupted);
        } finally {
            canceller.shutdownNow();
        }
    }
}
