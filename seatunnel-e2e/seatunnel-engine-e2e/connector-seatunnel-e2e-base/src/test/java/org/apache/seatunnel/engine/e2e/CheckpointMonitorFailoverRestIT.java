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
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.json.JsonValue;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * End-to-end regression coverage for the checkpoint monitor REST contract on a split Zeta cluster
 * ({@code GET /jobs/checkpoints/{jobId}} and {@code GET /jobs/checkpoints/history/{jobId}}).
 *
 * <p>These two endpoints are the only operator-facing answer to "is this job checkpointing, which
 * pipeline is holding the last state, and what happened to the checkpoint the job is about to
 * restore from?". The overview is served from a distributed map entry that is rewritten by every
 * checkpoint event, and the history endpoint reads the same entry with a pipeline id, a status and
 * a limit filter. Neither of them is exercised by an engine E2E test today: the existing coverage
 * either stubs the monitor service (unit test), asserts the in-memory window of a single node that
 * never fails over, or checks the checkpoints of a connector-specific job. Nothing asserts that the
 * monitor state survives the loss of the active master, that a read on the standby is the same
 * view, or that the endpoints stay total and well formed while the cluster is switching masters.
 *
 * <p>Three independent pieces can silently rot, and none of them is covered today:
 *
 * <ul>
 *   <li>continuity: the monitor entry lives in a Hazelcast IMap, so a master switch must keep every
 *       pipeline's cumulative counters, latest checkpoints and retained history, and must resume
 *       appending entries on the new master instead of starting a fresh, empty overview;
 *   <li>consistency: a snapshot must never report a negative/desynced counter, an in-progress
 *       counter that disagrees with its list, or a latest completed checkpoint that is not the
 *       newest retained entry; a checkpoint abandoned by the failover may be lost from the
 *       counters, but it must not leave a phantom in-progress entry behind;
 *   <li>read path: the overview and history endpoints must answer on every master member, including
 *       a read that races the failover, and must answer for an id the monitor does not know at all
 *       instead of failing the request.
 * </ul>
 *
 * <p>The test builds a real three-member split cluster (two masters, one fixed-slot worker), a
 * STREAMING {@code FakeSource -> Console} fixture with two independent pipelines, real periodic
 * checkpoints, a real master shutdown, and a poller that reads the standby's REST endpoints
 * throughout the switch. Every assertion is about checkpoint monitor state, checkpoint scheduling
 * and failover; the connectors are only fixtures and no connector, transform or SQL semantics are
 * asserted.
 */
@Slf4j
public class CheckpointMonitorFailoverRestIT {

    private static final String CONF_FILE =
            "checkpoint-monitor-failover/stream_two_pipelines_to_console.conf";

    /**
     * The two pipelines of {@link #CONF_FILE}, in source declaration order: one per FakeSource ->
     * Console pair. Pipeline ids are assigned in that order by the pipeline generator.
     */
    private static final int[] PIPELINE_IDS = {1, 2};

    /** Two masters and one worker must converge before the test starts. */
    private static final long CLUSTER_READY_TIMEOUT_SECONDS = 60;

    /** Jetty has to be reachable on every member before the REST assertions start. */
    private static final long JETTY_READY_TIMEOUT_SECONDS = 60;

    /** Bound for the job to reach RUNNING after submission or after a master failover. */
    private static final long JOB_STATE_TIMEOUT_SECONDS = 180;

    /**
     * Bound for the monitor state to advance. The fixture checkpoints every 500 ms, so this is
     * several orders of magnitude above the expected latency, but it also covers a checkpoint whose
     * barrier was in flight while the master was lost.
     */
    private static final long CHECKPOINT_PROGRESS_TIMEOUT_SECONDS = 180;

    /** Bound for the terminal cleanup of the monitor entry after the job reaches CANCELED. */
    private static final long MONITOR_CLEANUP_TIMEOUT_SECONDS = 60;

    /** Bound for the cancel RPC itself so a stalled reply cannot outlive the status wait. */
    private static final long CANCEL_TIMEOUT_SECONDS = 60;

    /** Checkpoints that must have completed per pipeline before the master switch. */
    private static final long MIN_COMPLETED_BEFORE_SWITCH = 4L;

    /**
     * Must be above the number of checkpoints the fixture can complete during the test, so that no
     * entry is evicted from the retained window and the pre-switch history can be compared exactly
     * with the post-switch one.
     */
    private static final int MONITOR_HISTORY_SIZE = 100;

    /** Slots of the single fixed-slot worker: two pipelines with parallelism 1 need four. */
    private static final int WORKER_SLOT_NUM = 6;

    /** Poll interval of the probe that reads the standby's REST endpoints across the switch. */
    private static final long PROBE_INTERVAL_MILLIS = 100L;

    /** A REST read that hangs longer than this is the regression this probe guards. */
    private static final int HTTP_CONNECT_TIMEOUT_MILLIS = 3_000;

    private static final int HTTP_READ_TIMEOUT_MILLIS = 15_000;

    @Test
    public void testCheckpointMonitorStateSurvivesMasterSwitch() throws Exception {
        String clusterName = TestUtils.getClusterName("CheckpointMonitorFailoverRestIT");
        long testStart = System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(5);

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        FailoverProbe probe = null;

        int master1HttpPort = getAvailablePort();
        int master2HttpPort = getAvailablePort();
        int workerHttpPort = getAvailablePort();

        try {
            SeaTunnelConfig masterNode1Config = buildNodeConfig(clusterName, master1HttpPort);
            SeaTunnelConfig masterNode2Config = buildNodeConfig(clusterName, master2HttpPort);
            SeaTunnelConfig workerNodeConfig = buildNodeConfig(clusterName, workerHttpPort);
            workerNodeConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(WORKER_SLOT_NUM);

            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            HazelcastInstanceImpl finalWorkerNode = workerNode;
            Awaitility.await()
                    .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3,
                                            finalWorkerNode.getCluster().getMembers().size(),
                                            "two masters and one worker must form one cluster"));

            awaitHttpReady(master1HttpPort);
            awaitHttpReady(master2HttpPort);
            awaitHttpReady(workerHttpPort);

            HazelcastInstanceImpl activeMasterNode = awaitActiveMaster(masterNode1, masterNode2);
            HazelcastInstanceImpl standbyMasterNode =
                    activeMasterNode == masterNode1 ? masterNode2 : masterNode1;
            int activeHttpPort =
                    activeMasterNode == masterNode1 ? master1HttpPort : master2HttpPort;
            int standbyHttpPort =
                    activeMasterNode == masterNode1 ? master2HttpPort : master1HttpPort;

            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            engineClient = new SeaTunnelClient(clientConfig);

            // ---------------------------------------------------------------------------------
            // 1. An unknown job id is answered, not rejected: dashboards poll ids whose monitor
            //    entry was already cleaned up, and both endpoints must stay total functions.
            // ---------------------------------------------------------------------------------
            long unknownJobId = Long.MAX_VALUE - 7L;
            HttpResult unknownOverview = httpGet(activeHttpPort, overviewPath(unknownJobId));
            Assertions.assertEquals(
                    200,
                    unknownOverview.status,
                    () ->
                            "an unknown job id must not fail the overview request: "
                                    + unknownOverview);
            JsonObject unknownOverviewJson = parseObject(unknownOverview, "unknown overview");
            Assertions.assertEquals(
                    String.valueOf(unknownJobId),
                    unknownOverviewJson.getString("jobId", null),
                    "the overview must echo the requested job id even when it knows nothing about it");
            Assertions.assertTrue(
                    unknownOverviewJson.getLong("generatedAt", -1L) > 0L,
                    "the overview must always stamp the response time");
            Assertions.assertFalse(
                    hasField(unknownOverviewJson, "pipelines"),
                    "an unknown job id must not report pipelines: " + unknownOverviewJson);

            HttpResult unknownHistory = httpGet(activeHttpPort, historyPath(unknownJobId, ""));
            Assertions.assertEquals(
                    200,
                    unknownHistory.status,
                    () -> "an unknown job id must not fail the history request: " + unknownHistory);
            Assertions.assertEquals(
                    0,
                    parseArray(unknownHistory, "unknown history").size(),
                    "an unknown job id must report an empty history, not an error");

            // ---------------------------------------------------------------------------------
            // 2. A real two-pipeline job accumulates per-pipeline monitor state. The snapshot is
            //    taken at an idle checkpoint boundary so the assertions are about a settled state.
            // ---------------------------------------------------------------------------------
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("CheckpointMonitorFailoverRestIT");
            ClientJobProxy job =
                    submitJob(
                            engineClient,
                            masterNode1Config,
                            jobConfig,
                            TestUtils.getResource(CONF_FILE));
            long jobId = job.getJobId();
            awaitJobStatus(job, JobStatus.RUNNING);

            Map<Integer, PipelineSnapshot> beforeSwitch =
                    awaitIdleSnapshot(activeHttpPort, jobId, MIN_COMPLETED_BEFORE_SWITCH);

            // The overview must report both pipelines independently: same job, different pipeline
            // ids, each with its own checkpoint sequence and its own retained history.
            Assertions.assertEquals(
                    new LinkedHashSet<>(asList(PIPELINE_IDS)),
                    beforeSwitch.keySet(),
                    "the monitor must report one entry per pipeline of the job");
            for (int pipelineId : PIPELINE_IDS) {
                PipelineSnapshot snapshot = beforeSwitch.get(pipelineId);
                Assertions.assertTrue(
                        snapshot.completed >= MIN_COMPLETED_BEFORE_SWITCH,
                        "pipeline "
                                + pipelineId
                                + " must complete checkpoints before the switch: "
                                + snapshot);
                Assertions.assertEquals(
                        0L,
                        snapshot.failed,
                        "a healthy run must not record failed checkpoints: " + snapshot);
                Assertions.assertEquals(
                        0L,
                        snapshot.inProgress,
                        "the idle boundary must not keep a checkpoint in progress: " + snapshot);
                // The window holds at most MONITOR_HISTORY_SIZE entries: a 500 ms fixture can
                // overflow it while the test waits for a joint idle sample, so the retained count
                // is the smaller of the lifetime count and the window capacity.
                Assertions.assertEquals(
                        Math.min(snapshot.completed + snapshot.failed, MONITOR_HISTORY_SIZE),
                        snapshot.historyIds.size(),
                        "the retained window must hold the newest checkpoints up to its capacity: "
                                + snapshot);
                Assertions.assertEquals(
                        snapshot.latestCompletedId,
                        snapshot.historyIds.get(0),
                        "the newest retained entry must be the latest completed checkpoint: "
                                + snapshot);
            }
            // A shared counter would give the two pipelines consecutive ids from one global
            // sequence (e.g. 4 and 7). Each pipeline owning its own coordinator must instead
            // expose its own 1..N sequence, so both counters independently start at one.
            for (int pipelineId : PIPELINE_IDS) {
                PipelineSnapshot snapshot = beforeSwitch.get(pipelineId);
                // A per-pipeline coordinator starts its own sequence at one, and the window keeps
                // the newest entries of that sequence. Comparing with the eligible range instead
                // of the lifetime total keeps the assertion true once the window has overflowed.
                Assertions.assertEquals(
                        expectedRetainedIds(snapshot.latestCompletedId),
                        new TreeSet<>(snapshot.historyIds),
                        "pipeline "
                                + pipelineId
                                + " must own an independent checkpoint sequence starting at 1,"
                                + " with only its newest "
                                + MONITOR_HISTORY_SIZE
                                + " entries retained: "
                                + snapshot);
            }

            // The history endpoint filters by pipeline, status and limit, and returns the newest
            // checkpoint first. A healthy run has no failed entries to filter out. Both pipelines
            // keep checkpointing between the overview read above and this history read, so the
            // history may legitimately contain newer entries; every baseline entry must still be
            // retained and the response must stay scoped to this job's pipelines.
            JsonArray allHistory = fetchHistory(activeHttpPort, jobId, "?limit=1000");
            Map<Integer, Set<Long>> historyIdByPipeline = groupHistoryByPipeline(allHistory);
            Assertions.assertEquals(
                    new LinkedHashSet<>(asList(PIPELINE_IDS)),
                    historyIdByPipeline.keySet(),
                    "the history endpoint must only report this job's pipelines: " + allHistory);
            for (int pipelineId : PIPELINE_IDS) {
                Set<Long> reported = historyIdByPipeline.get(pipelineId);
                Assertions.assertFalse(
                        reported.isEmpty(),
                        "the history endpoint must report the retained entries of pipeline "
                                + pipelineId
                                + ": "
                                + allHistory);
                // The fixture keeps checkpointing between the overview read above and this history
                // read, so a completion can evict the oldest baseline entry once the window is
                // full. Only the baseline entries inside the boundary of this read must be present,
                // exactly like the standby comparison below.
                Set<Long> baselineInsideWindow =
                        new TreeSet<>(beforeSwitch.get(pipelineId).historyIds);
                baselineInsideWindow.retainAll(expectedRetainedIds(Collections.max(reported)));
                Assertions.assertTrue(
                        reported.containsAll(baselineInsideWindow),
                        "the history endpoint must keep the baseline entries of pipeline "
                                + pipelineId
                                + " that are still inside its retained window, but reported "
                                + reported
                                + " for "
                                + baselineInsideWindow);
            }
            assertHistoryOrdering(allHistory);
            for (int pipelineId : PIPELINE_IDS) {
                JsonArray byPipeline =
                        fetchHistory(
                                activeHttpPort, jobId, "?pipelineId=" + pipelineId + "&limit=2");
                Assertions.assertEquals(
                        2, byPipeline.size(), "limit=2 must cap the per-pipeline history");
                for (JsonValue value : byPipeline.values()) {
                    Assertions.assertEquals(
                            pipelineId,
                            value.asObject().getInt("pipelineId", -1),
                            "the pipeline filter must not leak another pipeline's entry");
                }
            }
            Assertions.assertEquals(
                    0,
                    fetchHistory(activeHttpPort, jobId, "?status=FAILED").size(),
                    "a healthy run must not expose failed checkpoints through the status filter");

            // ---------------------------------------------------------------------------------
            // 3. The standby master serves the same distributed monitor entry, so an operator can
            //    query either master. History only ever grows (the window is far from full), which
            //    makes containment the one comparison that is stable while checkpoints advance.
            // ---------------------------------------------------------------------------------
            JsonObject standbyOverview = fetchOverview(standbyHttpPort, jobId);
            assertOverviewEnvelope(standbyOverview, jobId);
            Map<Integer, PipelineSnapshot> standbySnapshot = snapshotPipelines(standbyOverview);
            Assertions.assertEquals(
                    beforeSwitch.keySet(),
                    standbySnapshot.keySet(),
                    "the standby master must report the pipelines of the job as well");
            for (int pipelineId : PIPELINE_IDS) {
                PipelineSnapshot standby = standbySnapshot.get(pipelineId);
                // Only the baseline entries that are still inside the standby's window must
                // survive: the window can overflow between the two reads.
                Set<Long> baselineInsideWindow =
                        new TreeSet<>(beforeSwitch.get(pipelineId).historyIds);
                baselineInsideWindow.retainAll(
                        expectedRetainedIds(Collections.max(standby.historyIds)));
                Assertions.assertTrue(
                        standby.historyIds.containsAll(baselineInsideWindow),
                        "the standby master must retain the checkpoints the active master already"
                                + " reported for pipeline "
                                + pipelineId
                                + " that are still inside the retained window, but reported "
                                + standby.historyIds
                                + " for "
                                + baselineInsideWindow);
                Assertions.assertTrue(
                        standbySnapshot.get(pipelineId).triggered
                                >= beforeSwitch.get(pipelineId).triggered,
                        "counters must not go backwards when read from the standby");
            }

            // ---------------------------------------------------------------------------------
            // 4. Read the endpoints continuously while the active master is lost. A monitoring
            //    read that hangs for longer than the read timeout would stall every dashboard that
            //    polls a cluster during a failover, so a timeout counts as a regression while a
            //    transient routing failure during the switch is tolerated.
            // ---------------------------------------------------------------------------------
            FailoverProbe failoverProbe = new FailoverProbe(standbyHttpPort, jobId);
            probe = failoverProbe;
            failoverProbe.start();

            failoverProbe.beginSwitchWindow();
            activeMasterNode.shutdown();

            awaitCoordinatorActive(standbyMasterNode);
            final HazelcastInstanceImpl survivorNode = standbyMasterNode;
            Awaitility.await()
                    .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2,
                                            survivorNode.getCluster().getMembers().size(),
                                            "the surviving master and the worker must remain in the"
                                                    + " cluster"));
            // The switch is over: a probe read that started before this point overlapped it, and
            // the assertion below requires that at least one did.
            failoverProbe.endSwitchWindow();

            // ---------------------------------------------------------------------------------
            // 5. The new master keeps the monitor state and keeps appending to it: the pre-switch
            //    window is still there, both pipelines advance past their baseline, and the
            //    checkpoint that was in flight during the switch leaves no phantom behind.
            // ---------------------------------------------------------------------------------
            // The old master keeps checkpointing until it is gone, so the pre-switch baseline is
            // not
            // a threshold for the promoted master: the restored history can already be ahead of it
            // without the new master scheduling anything. Sample the promoted master itself and
            // require a checkpoint that completed after that sample.
            Map<Integer, PipelineSnapshot> afterPromotion =
                    awaitIdleSnapshot(standbyHttpPort, jobId, 0L);
            Map<Integer, Long> requiredAfterSwitch = new LinkedHashMap<>();
            for (int pipelineId : PIPELINE_IDS) {
                requiredAfterSwitch.put(pipelineId, afterPromotion.get(pipelineId).completed + 1L);
            }
            Map<Integer, PipelineSnapshot> afterSwitch =
                    awaitIdleSnapshot(standbyHttpPort, jobId, requiredAfterSwitch);
            for (int pipelineId : PIPELINE_IDS) {
                PipelineSnapshot before = beforeSwitch.get(pipelineId);
                PipelineSnapshot promoted = afterPromotion.get(pipelineId);
                PipelineSnapshot after = afterSwitch.get(pipelineId);
                Assertions.assertTrue(
                        after.completed > promoted.completed,
                        "pipeline "
                                + pipelineId
                                + " must complete new checkpoints on the new master instead of"
                                + " only restoring the ones the old master finished: "
                                + promoted
                                + " -> "
                                + after);
                Assertions.assertTrue(
                        after.triggered >= before.triggered,
                        "the triggered counter must survive the switch: "
                                + before
                                + " -> "
                                + after);
                Assertions.assertEquals(
                        0L, after.failed, "the restored run must not record failed checkpoints");
                Assertions.assertEquals(
                        0L,
                        after.inProgress,
                        "a checkpoint abandoned by the switch must not stay in progress: " + after);
                // The retained window is bounded by the pipeline's own sequence, but it is not
                // necessarily gap-free: a checkpoint that consumed an id and was in flight when
                // the old master left never completes, so the restored history can contain a hole.
                // The monitor evicts by the number of stored entries, not by an arithmetic id
                // range (PipelineCheckpointOverview#addHistory), so a full window with a hole can
                // legitimately retain ids below latest - capacity + 1. The oldest entry the new
                // master actually retained is therefore the only sound boundary for the pre-switch
                // entries that must survive; the checkpoint that completed after promotion is
                // required above.
                Assertions.assertTrue(
                        after.historyIds.size() <= MONITOR_HISTORY_SIZE,
                        "the retained window must not exceed its capacity for pipeline "
                                + pipelineId
                                + ": "
                                + after);
                Assertions.assertEquals(
                        after.latestCompletedId,
                        after.historyIds.get(0),
                        "the latest completed checkpoint of the new master must be retained: "
                                + after);
                for (long retainedId : after.historyIds) {
                    Assertions.assertTrue(
                            retainedId >= 1L && retainedId <= after.latestCompletedId,
                            "the retained entry "
                                    + retainedId
                                    + " of pipeline "
                                    + pipelineId
                                    + " must not be newer than the latest completed checkpoint "
                                    + after.latestCompletedId
                                    + ": "
                                    + after);
                }
                // Derive the required pre-switch entries from the observed counters instead of
                // accepting the oldest retained entry as the boundary: that boundary would also
                // accept a history that lost every pre-switch entry, because a complete loss
                // shrinks the reported window exactly like a legitimate eviction does. The
                // counters must be measured from the same baseline that supplied the ids: a
                // checkpoint completed between the pre-switch sample and the promoted-master
                // sample also evicts a pre-switch entry, so a delta anchored on the promoted
                // sample would demand entries the retained window no longer holds and fail a
                // healthy run. The monitor keeps the newest MONITOR_HISTORY_SIZE entries, so the
                // pre-switch entries that still fit after every observed completion must survive.
                Assertions.assertTrue(
                        after.completed >= before.completed && after.failed >= before.failed,
                        "the completed and failed counters must be monotonic across the switch for"
                                + " pipeline "
                                + pipelineId
                                + ": "
                                + before
                                + " -> "
                                + after);
                long newHistoryEntriesSinceBaseline =
                        (after.completed - before.completed) + (after.failed - before.failed);
                Set<Long> requiredPreSwitch =
                        newestPreSwitchEntries(
                                before.historyIds,
                                MONITOR_HISTORY_SIZE - newHistoryEntriesSinceBaseline);
                Assertions.assertTrue(
                        after.historyIds.containsAll(requiredPreSwitch),
                        "the new master must keep the newest pre-switch checkpoints that still fit"
                                + " in the retained window of pipeline "
                                + pipelineId
                                + " (capacity "
                                + MONITOR_HISTORY_SIZE
                                + ", new entries since the pre-switch baseline "
                                + newHistoryEntriesSinceBaseline
                                + "), expected at least "
                                + requiredPreSwitch
                                + " but reported "
                                + after.historyIds);
            }

            JsonObject restoredOverview = fetchOverview(standbyHttpPort, jobId);
            long updatedAt = restoredOverview.getLong("updatedAt", -1L);
            Assertions.assertTrue(
                    updatedAt >= testStart,
                    "the retained overview must still carry a real update timestamp, but was "
                            + updatedAt);
            JsonArray restoredHistory = fetchHistory(standbyHttpPort, jobId, "?limit=1000");
            assertHistoryOrdering(restoredHistory);
            Map<Integer, Set<Long>> restoredIdByPipeline = groupHistoryByPipeline(restoredHistory);
            // The history response is a separate read, so it can include completions that the
            // counter snapshot taken before it does not. Read the counters again after the
            // response: the delta then covers every completion up to the later read, which can
            // only over-count evictions, so the containment check stays sound instead of
            // demanding an entry the retained window may already have evicted.
            Map<Integer, PipelineSnapshot> historyCounters =
                    snapshotPipelines(fetchOverview(standbyHttpPort, jobId));
            Assertions.assertEquals(
                    new LinkedHashSet<>(asList(PIPELINE_IDS)),
                    historyCounters.keySet(),
                    "the overview read after the history response must still report every"
                            + " pipeline of the job: "
                            + historyCounters);
            for (int pipelineId : PIPELINE_IDS) {
                Set<Long> reported =
                        restoredIdByPipeline.getOrDefault(pipelineId, Collections.emptySet());
                Assertions.assertFalse(
                        reported.isEmpty(),
                        "the history endpoint must serve the retained entries of pipeline "
                                + pipelineId
                                + " after the switch");
                // Use the same counter-derived window as the overview assertion, measured from
                // the pre-switch baseline that supplied the ids: the oldest reported entry cannot
                // be the boundary, because a response that dropped the whole pre-switch baseline
                // would define a smaller window and pass.
                Assertions.assertTrue(
                        historyCounters.get(pipelineId).completed
                                        >= afterSwitch.get(pipelineId).completed
                                && historyCounters.get(pipelineId).failed
                                        >= afterSwitch.get(pipelineId).failed,
                        "the completed and failed counters must be monotonic for pipeline "
                                + pipelineId
                                + ": "
                                + afterSwitch.get(pipelineId)
                                + " -> "
                                + historyCounters.get(pipelineId));
                long newHistoryEntriesSinceBaseline =
                        (historyCounters.get(pipelineId).completed
                                        - beforeSwitch.get(pipelineId).completed)
                                + (historyCounters.get(pipelineId).failed
                                        - beforeSwitch.get(pipelineId).failed);
                Set<Long> requiredPreSwitch =
                        newestPreSwitchEntries(
                                beforeSwitch.get(pipelineId).historyIds,
                                MONITOR_HISTORY_SIZE - newHistoryEntriesSinceBaseline);
                Assertions.assertTrue(
                        reported.containsAll(requiredPreSwitch),
                        "the history endpoint must serve the newest pre-switch entries of pipeline "
                                + pipelineId
                                + " that still fit in the retained window (capacity "
                                + MONITOR_HISTORY_SIZE
                                + ", new entries since the pre-switch baseline "
                                + newHistoryEntriesSinceBaseline
                                + "), expected at least "
                                + requiredPreSwitch
                                + " but reported "
                                + reported);
            }

            // The safety valve on the probe: it must have served a meaningful number of reads, and
            // none of them may have hung past the read timeout or returned a broken payload. The
            // probe has to finish an in-flight read before this point, otherwise a read that is
            // still pending could time out after the anomaly list was inspected.
            failoverProbe.stop();
            log.info(
                    "Failover probe: {} successful reads, max latency {} ms, anomalies {}",
                    failoverProbe.getResponses(),
                    failoverProbe.getMaxLatencyMillis(),
                    failoverProbe.getAnomalies());
            Assertions.assertTrue(
                    failoverProbe.getResponses() >= 5,
                    "the probe must have completed several reads, but only "
                            + failoverProbe.getResponses()
                            + " did");
            Assertions.assertTrue(
                    failoverProbe.observedReadDuringSwitch(),
                    "the probe must have read the overview while the master switched; a count that"
                            + " only contains reads issued after promotion cannot show that the"
                            + " read served during the switch itself stayed bounded");
            Assertions.assertTrue(
                    failoverProbe.getAnomalies().isEmpty(),
                    () ->
                            "reads served during the master switch must stay bounded and well"
                                    + " formed, but observed: "
                                    + failoverProbe.getAnomalies());

            // ---------------------------------------------------------------------------------
            // 6. Terminal lifecycle: when the job is cancelled the monitor entry is released, so
            //    a long-lived cluster does not retain checkpoint state for jobs that no longer
            //    exist. This is the memory-bound half of the same contract.
            // ---------------------------------------------------------------------------------
            // Bound the cancel RPC itself: a stalled reply must not hold the test past the
            // bounded status wait that follows it.
            ExecutorService cancelExecutor = Executors.newSingleThreadExecutor();
            try {
                Future<?> cancel = cancelExecutor.submit(job::cancelJob);
                cancel.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } finally {
                cancelExecutor.shutdownNow();
            }
            awaitJobStatus(job, JobStatus.CANCELED);
            Awaitility.await()
                    .atMost(MONITOR_CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JsonObject cancelledOverview =
                                        fetchOverview(standbyHttpPort, jobId);
                                Assertions.assertFalse(
                                        hasField(cancelledOverview, "pipelines"),
                                        "a cancelled job must release its monitor entry, but the"
                                                + " overview still reports pipelines: "
                                                + cancelledOverview);
                                Assertions.assertEquals(
                                        0,
                                        fetchHistory(standbyHttpPort, jobId, "").size(),
                                        "a cancelled job must release its retained history");
                            });
        } finally {
            // Every started member gets its own shutdown attempt: a failure in the probe or the
            // client must not leave the test cluster running.
            if (probe != null) {
                try {
                    probe.stop();
                } catch (Throwable t) {
                    log.warn("Failover probe did not stop cleanly", t);
                }
            }
            if (engineClient != null) {
                try {
                    engineClient.close();
                } catch (Throwable t) {
                    log.warn("Engine client did not close cleanly", t);
                }
            }
            shutdown(workerNode);
            shutdown(masterNode1);
            shutdown(masterNode2);
        }
    }

    @Test
    public void testElectionMonitorEndpointsAcrossMasterFailover() throws Exception {
        String clusterName = TestUtils.getClusterName("ElectionMonitorFailoverRestIT");

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl masterNode3 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;

        int master1HttpPort = getAvailablePort();
        int master2HttpPort = getAvailablePort();
        int master3HttpPort = getAvailablePort();
        int workerHttpPort = getAvailablePort();

        try {
            SeaTunnelConfig masterNode1Config = buildNodeConfig(clusterName, master1HttpPort);
            SeaTunnelConfig masterNode2Config = buildNodeConfig(clusterName, master2HttpPort);
            SeaTunnelConfig masterNode3Config = buildNodeConfig(clusterName, master3HttpPort);
            SeaTunnelConfig workerNodeConfig = buildNodeConfig(clusterName, workerHttpPort);
            workerNodeConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(WORKER_SLOT_NUM);

            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);
            masterNode3 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode3Config);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            HazelcastInstanceImpl finalWorkerNode = workerNode;
            Awaitility.await()
                    .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            4,
                                            finalWorkerNode.getCluster().getMembers().size(),
                                            "three masters and one worker must form one cluster"));

            awaitHttpReady(master1HttpPort);
            awaitHttpReady(master2HttpPort);
            awaitHttpReady(master3HttpPort);
            awaitHttpReady(workerHttpPort);

            List<HazelcastInstanceImpl> allMasters =
                    Arrays.asList(masterNode1, masterNode2, masterNode3);
            Map<HazelcastInstanceImpl, Integer> portByNode = new LinkedHashMap<>();
            portByNode.put(masterNode1, master1HttpPort);
            portByNode.put(masterNode2, master2HttpPort);
            portByNode.put(masterNode3, master3HttpPort);
            portByNode.put(workerNode, workerHttpPort);

            HazelcastInstanceImpl initialActiveMaster = awaitActiveMasterFrom(allMasters);
            int initialActiveHttpPort = portByNode.get(initialActiveMaster);
            String initialMasterAddress = formatMemberAddress(initialActiveMaster);

            // Observe pre-failover roles on active master, both standbys, and the worker.
            awaitElectionOverview(
                    initialActiveHttpPort, 1, 3, true, initialMasterAddress, 0L, "SUCCEEDED");
            for (HazelcastInstanceImpl master : allMasters) {
                if (master != initialActiveMaster) {
                    JsonObject standbyBefore =
                            awaitElectionOverview(
                                    portByNode.get(master),
                                    0,
                                    3,
                                    false,
                                    initialMasterAddress,
                                    0L,
                                    null);
                    Assertions.assertTrue(
                            requireObject(standbyBefore, "latestActivation").isEmpty(),
                            "standby master must not report an activation before taking over: "
                                    + standbyBefore);
                }
            }
            awaitElectionOverview(workerHttpPort, 0, 3, false, initialMasterAddress, 0L, null);

            // Submit a real running streaming job so failover must restore exactly one active job.
            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            engineClient = new SeaTunnelClient(clientConfig);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("ElectionMonitorFailoverRestIT");
            ClientJobProxy job =
                    submitJob(
                            engineClient,
                            masterNode1Config,
                            jobConfig,
                            TestUtils.getResource(CONF_FILE));
            long jobId = job.getJobId();
            awaitJobStatus(job, JobStatus.RUNNING);
            awaitIdleSnapshot(initialActiveHttpPort, jobId, 1L);

            // Force failover by shutting down the active master.
            List<HazelcastInstanceImpl> survivingMasters = new ArrayList<>();
            for (HazelcastInstanceImpl master : allMasters) {
                if (master != initialActiveMaster) {
                    survivingMasters.add(master);
                }
            }
            initialActiveMaster.shutdown();

            HazelcastInstanceImpl newActiveMaster = awaitActiveMasterFrom(survivingMasters);
            HazelcastInstanceImpl survivingStandby =
                    survivingMasters.get(0) == newActiveMaster
                            ? survivingMasters.get(1)
                            : survivingMasters.get(0);
            int newActiveHttpPort = portByNode.get(newActiveMaster);
            int survivingStandbyHttpPort = portByNode.get(survivingStandby);
            String newMasterAddress = formatMemberAddress(newActiveMaster);
            Assertions.assertNotEquals(
                    initialMasterAddress,
                    newMasterAddress,
                    "a different master must be elected after forced failover");

            Awaitility.await()
                    .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3,
                                            newActiveMaster.getCluster().getMembers().size(),
                                            "two surviving masters and one worker must remain"));

            // 1. New active master reports role, masterChanges, activation, and restoredJobCount=1.
            final JsonObject[] newMasterOverviewRef = new JsonObject[1];
            Awaitility.await()
                    .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JsonObject overview = fetchElectionOverview(newActiveHttpPort);
                                Assertions.assertEquals(
                                        1, overview.getInt("activeMasterCount", -1));
                                Assertions.assertEquals(2, overview.getInt("totalMasterCount", -1));
                                Assertions.assertTrue(
                                        overview.getBoolean("coordinatorActive", false));
                                Assertions.assertEquals(
                                        newMasterAddress,
                                        overview.getString("masterAddress", null));
                                Assertions.assertTrue(
                                        overview.getLong("masterChanges", 0L) >= 1L,
                                        "new master must record the master change: " + overview);

                                JsonObject inProgress = requireObject(overview, "inProgress");
                                Assertions.assertFalse(inProgress.getBoolean("activating", true));
                                Assertions.assertFalse(inProgress.getBoolean("jobRestoring", true));

                                JsonObject latestActivation =
                                        requireObject(overview, "latestActivation");
                                Assertions.assertEquals(
                                        "SUCCEEDED", latestActivation.getString("status", null));

                                JsonObject latestJobRestore =
                                        requireObject(overview, "latestJobRestore");
                                Assertions.assertEquals(
                                        "COMPLETED", latestJobRestore.getString("status", null));
                                Assertions.assertEquals(
                                        1, latestJobRestore.getInt("restoredJobCount", -1));
                                Assertions.assertEquals(
                                        0, latestJobRestore.getInt("failedJobCount", -1));
                                newMasterOverviewRef[0] = overview;
                            });

            JsonArray newMasterHistory = fetchElectionHistory(newActiveHttpPort, "?limit=20");
            Assertions.assertEquals(
                    requireArray(newMasterOverviewRef[0], "history").toString(),
                    newMasterHistory.toString(),
                    "history endpoint must match overview history order on the new master");
            int jobRestoreIndex = -1;
            int activationIndex = -1;
            int masterChangedIndex = -1;
            for (int i = 0; i < newMasterHistory.size(); i++) {
                JsonObject event = newMasterHistory.get(i).asObject();
                String eventType = event.getString("eventType", null);
                if ("JOB_RESTORE_COMPLETED".equals(eventType) && jobRestoreIndex == -1) {
                    jobRestoreIndex = i;
                    Assertions.assertEquals(1, event.getInt("restoredJobCount", -1));
                    Assertions.assertEquals(0, event.getInt("failedJobCount", -1));
                } else if ("ACTIVATION_SUCCEEDED".equals(eventType) && activationIndex == -1) {
                    activationIndex = i;
                } else if ("MASTER_CHANGED".equals(eventType) && masterChangedIndex == -1) {
                    masterChangedIndex = i;
                    Assertions.assertEquals(
                            initialMasterAddress, event.getString("previousMasterAddress", null));
                    Assertions.assertEquals(
                            newMasterAddress, event.getString("masterAddress", null));
                }
            }
            Assertions.assertTrue(
                    jobRestoreIndex >= 0 && activationIndex >= 0 && masterChangedIndex >= 0,
                    "new master history must contain MASTER_CHANGED, ACTIVATION_SUCCEEDED, and"
                            + " JOB_RESTORE_COMPLETED: "
                            + newMasterHistory);
            Assertions.assertTrue(
                    jobRestoreIndex < masterChangedIndex && activationIndex < masterChangedIndex,
                    "history must be ordered newest-first with activation and job restore newer"
                            + " than MASTER_CHANGED: "
                            + newMasterHistory);

            JsonArray filteredRestores =
                    fetchElectionHistory(
                            newActiveHttpPort, "?eventType=job_restore_completed&limit=5");
            Assertions.assertEquals(1, filteredRestores.size());
            Assertions.assertEquals(
                    "JOB_RESTORE_COMPLETED",
                    filteredRestores.get(0).asObject().getString("eventType", null));

            // Verify real Jetty ExceptionHandlingFilter rejects invalid query parameters with 400.
            Assertions.assertEquals(
                    400,
                    httpGet(
                                    newActiveHttpPort,
                                    RestConstant.REST_URL_CLUSTER_ELECTION_HISTORY + "?limit=0")
                            .status);
            Assertions.assertEquals(
                    400,
                    httpGet(
                                    newActiveHttpPort,
                                    RestConstant.REST_URL_CLUSTER_ELECTION_HISTORY
                                            + "?eventType=UNKNOWN")
                            .status);

            // 2. Surviving standby master observes the new master without becoming active.
            JsonObject standbyAfter =
                    awaitElectionOverview(
                            survivingStandbyHttpPort, 0, 2, false, newMasterAddress, 1L, null);
            Assertions.assertTrue(
                    requireObject(standbyAfter, "latestActivation").isEmpty(),
                    "surviving standby must keep latestActivation empty: " + standbyAfter);
            Assertions.assertTrue(
                    requireObject(standbyAfter, "latestJobRestore").isEmpty(),
                    "surviving standby must keep latestJobRestore empty: " + standbyAfter);
            assertMasterChangedRecorded(
                    survivingStandbyHttpPort, initialMasterAddress, newMasterAddress);

            // 3. Surviving worker observes the same master transition locally.
            JsonObject workerAfter =
                    awaitElectionOverview(workerHttpPort, 0, 2, false, newMasterAddress, 1L, null);
            Assertions.assertTrue(
                    requireObject(workerAfter, "latestActivation").isEmpty(),
                    "worker must keep latestActivation empty: " + workerAfter);
            assertMasterChangedRecorded(workerHttpPort, initialMasterAddress, newMasterAddress);

            awaitJobStatus(job, JobStatus.RUNNING);
            ExecutorService cancelExecutor = Executors.newSingleThreadExecutor();
            try {
                Future<?> cancel = cancelExecutor.submit(job::cancelJob);
                cancel.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } finally {
                cancelExecutor.shutdownNow();
            }
            awaitJobStatus(job, JobStatus.CANCELED);
        } finally {
            if (engineClient != null) {
                try {
                    engineClient.close();
                } catch (Throwable t) {
                    log.warn("Engine client did not close cleanly", t);
                }
            }
            shutdown(workerNode);
            shutdown(masterNode1);
            shutdown(masterNode2);
            shutdown(masterNode3);
        }
    }

    private static HazelcastInstanceImpl awaitActiveMasterFrom(
            List<HazelcastInstanceImpl> candidates) {
        final HazelcastInstanceImpl[] activeRef = new HazelcastInstanceImpl[1];
        Awaitility.await()
                .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            activeRef[0] = null;
                            for (HazelcastInstanceImpl candidate : candidates) {
                                if (isCoordinatorActive(candidate)) {
                                    activeRef[0] = candidate;
                                    break;
                                }
                            }
                            Assertions.assertNotNull(
                                    activeRef[0],
                                    "one candidate master must become the active coordinator");
                        });
        return activeRef[0];
    }

    private static String formatMemberAddress(HazelcastInstanceImpl node) {
        Address address = node.getCluster().getLocalMember().getAddress();
        return address.getHost() + ":" + address.getPort();
    }

    private static JsonObject fetchElectionOverview(int httpPort) throws IOException {
        HttpResult result = httpGet(httpPort, RestConstant.REST_URL_CLUSTER_ELECTION);
        Assertions.assertEquals(
                200, result.status, () -> "GET /cluster/election failed: " + result);
        return parseObject(result, "election overview");
    }

    private static JsonArray fetchElectionHistory(int httpPort, String query) throws IOException {
        HttpResult result =
                httpGet(httpPort, RestConstant.REST_URL_CLUSTER_ELECTION_HISTORY + query);
        Assertions.assertEquals(
                200, result.status, () -> "GET /cluster/election/history failed: " + result);
        return parseArray(result, "election history");
    }

    private static JsonObject awaitElectionOverview(
            int httpPort,
            int expectedActiveMasterCount,
            int expectedTotalMasterCount,
            boolean expectedCoordinatorActive,
            String expectedMasterAddress,
            long minMasterChanges,
            String expectedActivationStatus) {
        final JsonObject[] overviewRef = new JsonObject[1];
        Awaitility.await()
                .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JsonObject overview = fetchElectionOverview(httpPort);
                            Assertions.assertTrue(overview.getLong("generatedAt", 0L) > 0L);
                            Assertions.assertEquals(
                                    expectedActiveMasterCount,
                                    overview.getInt("activeMasterCount", -1));
                            Assertions.assertEquals(
                                    expectedTotalMasterCount,
                                    overview.getInt("totalMasterCount", -1));
                            Assertions.assertEquals(
                                    expectedCoordinatorActive,
                                    overview.getBoolean(
                                            "coordinatorActive", !expectedCoordinatorActive));
                            Assertions.assertEquals(
                                    expectedMasterAddress,
                                    overview.getString("masterAddress", null));
                            Assertions.assertTrue(
                                    overview.getLong("masterChanges", -1L) >= minMasterChanges,
                                    "expected masterChanges >= "
                                            + minMasterChanges
                                            + " but got "
                                            + overview);
                            if (expectedActivationStatus != null) {
                                Assertions.assertEquals(
                                        expectedActivationStatus,
                                        requireObject(overview, "latestActivation")
                                                .getString("status", null));
                            }
                            overviewRef[0] = overview;
                        });
        return overviewRef[0];
    }

    private static void assertMasterChangedRecorded(
            int httpPort, String previousMasterAddress, String newMasterAddress)
            throws IOException {
        JsonArray events = fetchElectionHistory(httpPort, "?eventType=MASTER_CHANGED&limit=5");
        Assertions.assertFalse(
                events.isEmpty(), "expected MASTER_CHANGED history entry on port " + httpPort);
        JsonObject latestChange = events.get(0).asObject();
        Assertions.assertEquals("MASTER_CHANGED", latestChange.getString("eventType", null));
        Assertions.assertEquals(
                previousMasterAddress, latestChange.getString("previousMasterAddress", null));
        Assertions.assertEquals(newMasterAddress, latestChange.getString("masterAddress", null));
    }

    // --------------------------------------------------------------------------------------------
    // Cluster and job helpers
    // --------------------------------------------------------------------------------------------

    private static SeaTunnelConfig buildNodeConfig(String clusterName, int httpPort) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
        // The job must queue instead of being rejected if the worker registers its slot pool after
        // the first resource pre-application.
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setPort(httpPort);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        // Read once by SeaTunnelServer when the checkpoint monitor service is created, so it has to
        // be set before the node starts.
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .setMonitorHistorySize(MONITOR_HISTORY_SIZE);
        return seaTunnelConfig;
    }

    private static ClientJobProxy submitJob(
            SeaTunnelClient engineClient,
            SeaTunnelConfig seaTunnelConfig,
            JobConfig jobConfig,
            String configFile)
            throws Exception {
        ClientJobExecutionEnvironment environment =
                engineClient.createExecutionContext(configFile, jobConfig, seaTunnelConfig);
        return environment.execute();
    }

    private static SeaTunnelServer serverOf(HazelcastInstanceImpl node) {
        return node.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static HazelcastInstanceImpl awaitActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        final HazelcastInstanceImpl[] activeMasterRef = new HazelcastInstanceImpl[1];
        Awaitility.await()
                .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            activeMasterRef[0] = findActiveMaster(masterNode1, masterNode2);
                            Assertions.assertNotNull(
                                    activeMasterRef[0],
                                    "the cluster must have exactly one active coordinator");
                        });
        return activeMasterRef[0];
    }

    private static HazelcastInstanceImpl findActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        if (isCoordinatorActive(masterNode1)) {
            return masterNode1;
        }
        if (isCoordinatorActive(masterNode2)) {
            return masterNode2;
        }
        return null;
    }

    private static void awaitCoordinatorActive(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        isCoordinatorActive(node),
                                        "the surviving master must take over the coordinator"));
    }

    /**
     * Returns whether this member currently owns the coordinator. Asking an inactive master for its
     * coordinator service throws, so that answer is translated into {@code false}.
     */
    private static boolean isCoordinatorActive(HazelcastInstanceImpl node) {
        if (node == null || !node.getLifecycleService().isRunning()) {
            return false;
        }
        SeaTunnelServer server = serverOf(node);
        try {
            return server.getCoordinatorService().isCoordinatorActive();
        } catch (SeaTunnelEngineException e) {
            return false;
        }
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expected) {
        Awaitility.await()
                .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        job.getJobStatus(),
                                        "the job must reach " + expected));
    }

    private static void shutdown(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            if (node.getLifecycleService().isRunning()) {
                node.shutdown();
            }
        } catch (Throwable t) {
            log.warn("Member did not shut down cleanly", t);
        }
    }

    private static List<Integer> asList(int[] values) {
        List<Integer> result = new ArrayList<>(values.length);
        for (int value : values) {
            result.add(value);
        }
        return result;
    }

    // --------------------------------------------------------------------------------------------
    // Monitor snapshot assertions
    // --------------------------------------------------------------------------------------------

    /**
     * Returns the checkpoint ids the retained window must hold for a pipeline whose newest
     * completed checkpoint is {@code latestCompletedId}. The window is a count, not a duration, so
     * a pipeline that completed more checkpoints than the window keeps only its newest entries and
     * an evicted id is a covered-by-the-window question instead of a lost-history bug.
     */
    private static Set<Long> expectedRetainedIds(long latestCompletedId) {
        Set<Long> ids = new TreeSet<>();
        long oldestRetained = Math.max(1L, latestCompletedId - MONITOR_HISTORY_SIZE + 1L);
        for (long id = oldestRetained; id <= latestCompletedId; id++) {
            ids.add(id);
        }
        return ids;
    }

    /**
     * Polls the overview until every pipeline has completed at least {@code minCompleted}
     * checkpoints and no pipeline has a checkpoint in progress, then returns that settled snapshot.
     */
    private static Map<Integer, PipelineSnapshot> awaitIdleSnapshot(
            int httpPort, long jobId, long minCompleted) {
        Map<Integer, Long> minCompletedByPipeline = new LinkedHashMap<>();
        for (int pipelineId : PIPELINE_IDS) {
            minCompletedByPipeline.put(pipelineId, minCompleted);
        }
        return awaitIdleSnapshot(httpPort, jobId, minCompletedByPipeline);
    }

    /**
     * Polls the overview until every pipeline reaches its own completed-checkpoint floor and no
     * pipeline has a checkpoint in progress, then returns that settled snapshot.
     */
    private static Map<Integer, PipelineSnapshot> awaitIdleSnapshot(
            int httpPort, long jobId, Map<Integer, Long> minCompletedByPipeline) {
        final Map<Integer, PipelineSnapshot>[] settled = new Map[1];
        Awaitility.await()
                .atMost(CHECKPOINT_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JsonObject overview = fetchOverview(httpPort, jobId);
                            assertOverviewEnvelope(overview, jobId);
                            Map<Integer, PipelineSnapshot> snapshot = snapshotPipelines(overview);
                            Assertions.assertEquals(
                                    new LinkedHashSet<>(asList(PIPELINE_IDS)),
                                    snapshot.keySet(),
                                    "the monitor must report every pipeline of the job: "
                                            + overview);
                            for (int pipelineId : PIPELINE_IDS) {
                                PipelineSnapshot pipeline = snapshot.get(pipelineId);
                                long pipelineFloor =
                                        minCompletedByPipeline.getOrDefault(
                                                pipelineId, Long.MAX_VALUE);
                                Assertions.assertTrue(
                                        pipeline.completed >= pipelineFloor,
                                        "pipeline "
                                                + pipelineId
                                                + " must reach "
                                                + pipelineFloor
                                                + " completed checkpoints: "
                                                + pipeline);
                                Assertions.assertEquals(
                                        0L,
                                        pipeline.inProgress,
                                        "the snapshot must be taken at an idle checkpoint"
                                                + " boundary: "
                                                + pipeline);
                            }
                            settled[0] = snapshot;
                        });
        return settled[0];
    }

    private static void assertOverviewEnvelope(JsonObject overview, long jobId) {
        Assertions.assertNotNull(overview, "the overview response must be a JSON object");
        Assertions.assertEquals(
                String.valueOf(jobId),
                overview.getString("jobId", null),
                "the overview must answer for the requested job id: " + overview);
        long generatedAt = overview.getLong("generatedAt", -1L);
        long now = System.currentTimeMillis();
        Assertions.assertTrue(
                generatedAt > 0L && generatedAt <= now + TimeUnit.SECONDS.toMillis(5),
                "generatedAt must be a real response timestamp, but was " + generatedAt);
        Assertions.assertTrue(
                overview.getLong("updatedAt", -1L) > 0L || !hasField(overview, "pipelines"),
                "an overview that reports pipelines must also report when it was last updated: "
                        + overview);
    }

    /**
     * Converts one overview response into a per-pipeline snapshot, asserting the internal
     * consistency of every pipeline entry on the way. All comparisons come from this single
     * response, so they are stable even though the coordinator keeps checkpointing.
     */
    private static Map<Integer, PipelineSnapshot> snapshotPipelines(JsonObject overview) {
        JsonValue pipelinesValue = overview.get("pipelines");
        Assertions.assertNotNull(
                pipelinesValue, "an existing monitor entry must report its pipelines");
        JsonArray pipelines = pipelinesValue.asArray();
        Map<Integer, PipelineSnapshot> snapshot = new LinkedHashMap<>();
        for (JsonValue pipelineValue : pipelines.values()) {
            JsonObject pipeline = pipelineValue.asObject();
            int pipelineId = pipeline.getInt("pipelineId", -1);
            Assertions.assertTrue(
                    pipelineId > 0, "a pipeline entry must carry its id: " + pipeline);
            Assertions.assertFalse(
                    snapshot.containsKey(pipelineId),
                    "a pipeline must be reported once, but " + pipelineId + " is duplicated");

            JsonObject counts = requireObject(pipeline, "counts");
            long triggered = requireNonNegative(counts, "triggered", pipelineId);
            long completed = requireNonNegative(counts, "completed", pipelineId);
            long failed = requireNonNegative(counts, "failed", pipelineId);
            long inProgressCount = requireNonNegative(counts, "inProgress", pipelineId);
            requireNonNegative(counts, "restored", pipelineId);

            JsonArray inProgress = requireArray(pipeline, "inProgress");
            Assertions.assertEquals(
                    inProgressCount,
                    inProgress.size(),
                    "the in-progress counter must match the in-progress list of pipeline "
                            + pipelineId);
            Assertions.assertTrue(
                    triggered >= completed + failed,
                    "triggered must account for every completed and failed checkpoint of pipeline "
                            + pipelineId
                            + ", but was triggered="
                            + triggered
                            + ", completed="
                            + completed
                            + ", failed="
                            + failed);

            JsonArray history = requireArray(pipeline, "history");
            Assertions.assertTrue(
                    history.size() <= MONITOR_HISTORY_SIZE,
                    "the retained history of pipeline "
                            + pipelineId
                            + " must stay inside the configured window");
            List<Long> historyIds = new ArrayList<>(history.size());
            for (JsonValue historyValue : history.values()) {
                JsonObject entry = historyValue.asObject();
                Assertions.assertEquals(
                        pipelineId,
                        entry.getInt("pipelineId", -1),
                        "a retained entry must belong to the pipeline that reported it: " + entry);
                JsonObject checkpoint = requireObject(entry, "checkpoint");
                long checkpointId = checkpoint.getLong("checkpointId", -1L);
                Assertions.assertTrue(
                        checkpointId > 0L,
                        "a retained checkpoint must carry its id: " + checkpoint);
                Assertions.assertEquals(
                        "COMPLETED",
                        checkpoint.getString("status", null),
                        "a healthy run must only retain completed checkpoints: " + checkpoint);
                Assertions.assertTrue(
                        checkpoint.getLong("triggerTimestamp", 0L) > 0L,
                        "a retained checkpoint must carry its trigger timestamp: " + checkpoint);
                Assertions.assertTrue(
                        checkpoint.getLong("completedTimestamp", -1L)
                                >= checkpoint.getLong("triggerTimestamp", 0L),
                        "a completed checkpoint must not complete before it was triggered: "
                                + checkpoint);
                Assertions.assertTrue(
                        checkpoint.getLong("durationMillis", -1L) >= 0L,
                        "a completed checkpoint must report a non-negative duration: "
                                + checkpoint);
                Assertions.assertTrue(
                        checkpoint.getLong("stateSize", -1L) >= 0L,
                        "a completed checkpoint must report a non-negative state size: "
                                + checkpoint);
                historyIds.add(checkpointId);
            }

            long latestCompletedId = -1L;
            JsonValue latestCompleted = pipeline.get("latestCompleted");
            if (latestCompleted != null && !latestCompleted.isNull()) {
                latestCompletedId = latestCompleted.asObject().getLong("checkpointId", -1L);
                Assertions.assertTrue(
                        latestCompletedId > 0L,
                        "latestCompleted must carry a checkpoint id when it is reported");
                Assertions.assertEquals(
                        latestCompletedId,
                        historyIds.isEmpty() ? -1L : historyIds.get(0),
                        "latestCompleted must be the newest retained checkpoint of pipeline "
                                + pipelineId
                                + ", history="
                                + historyIds);
            }

            snapshot.put(
                    pipelineId,
                    new PipelineSnapshot(
                            triggered,
                            completed,
                            failed,
                            inProgressCount,
                            historyIds,
                            latestCompletedId));
        }
        return snapshot;
    }

    private static boolean hasField(JsonObject object, String field) {
        JsonValue value = object.get(field);
        return value != null && !value.isNull();
    }

    private static JsonObject requireObject(JsonObject parent, String field) {
        JsonValue value = parent.get(field);
        Assertions.assertNotNull(
                value, "the monitor response must contain the '" + field + "' object");
        Assertions.assertFalse(
                value.isNull(), "the monitor response must not null the '" + field + "' object");
        Assertions.assertTrue(
                value.isObject(),
                "the monitor response field '" + field + "' must be an object: " + parent);
        return value.asObject();
    }

    private static JsonArray requireArray(JsonObject parent, String field) {
        JsonValue value = parent.get(field);
        Assertions.assertNotNull(
                value, "the monitor response must contain the '" + field + "' array");
        Assertions.assertTrue(
                value.isArray(),
                "the monitor response field '" + field + "' must be an array: " + parent);
        return value.asArray();
    }

    private static long requireNonNegative(JsonObject counts, String field, int pipelineId) {
        long value = counts.getLong(field, -1L);
        Assertions.assertTrue(
                value >= 0L,
                "the '"
                        + field
                        + "' counter of pipeline "
                        + pipelineId
                        + " must not be negative, but was "
                        + value
                        + " in "
                        + counts);
        return value;
    }

    private static long checkpointId(JsonObject historyEntry) {
        JsonObject checkpoint = historyEntry.get("checkpoint").asObject();
        return checkpoint.getLong("checkpointId", -1L);
    }

    /**
     * Groups history entries by the {@code pipelineId} of the response. Every pipeline owns its own
     * checkpoint sequence starting at one, so a checkpoint id from one pipeline must never satisfy
     * a retention check for another pipeline.
     */
    private static Map<Integer, Set<Long>> groupHistoryByPipeline(JsonArray history) {
        Map<Integer, Set<Long>> idByPipeline = new LinkedHashMap<>();
        for (JsonValue value : history.values()) {
            JsonObject entry = value.asObject();
            idByPipeline
                    .computeIfAbsent(entry.getInt("pipelineId", -1), pipelineId -> new TreeSet<>())
                    .add(checkpointId(entry));
        }
        return idByPipeline;
    }

    /**
     * Returns the newest pre-switch checkpoint ids that still fit in a retained window of {@code
     * budget} entries. The monitor keeps the newest entries, so these are exactly the ones a
     * promoted master must still serve; an empty set means the new entries fill the window.
     */
    private static Set<Long> newestPreSwitchEntries(Collection<Long> preSwitchIds, long budget) {
        List<Long> newestFirst = new ArrayList<>(preSwitchIds);
        newestFirst.sort(Collections.reverseOrder());
        Set<Long> required = new TreeSet<>();
        for (int i = 0; i < newestFirst.size() && i < budget; i++) {
            required.add(newestFirst.get(i));
        }
        return required;
    }

    private static void assertHistoryOrdering(JsonArray history) {
        long previousTriggerTimestamp = Long.MAX_VALUE;
        for (JsonValue value : history.values()) {
            JsonObject entry = value.asObject();
            JsonObject checkpoint = requireObject(entry, "checkpoint");
            long triggerTimestamp = checkpoint.getLong("triggerTimestamp", -1L);
            Assertions.assertTrue(
                    triggerTimestamp > 0L,
                    "a history entry must carry its checkpoint timestamp: " + entry);
            Assertions.assertTrue(
                    triggerTimestamp <= previousTriggerTimestamp,
                    "the history endpoint must return the newest checkpoint first, but "
                            + triggerTimestamp
                            + " follows "
                            + previousTriggerTimestamp);
            previousTriggerTimestamp = triggerTimestamp;
        }
    }

    // --------------------------------------------------------------------------------------------
    // REST helpers
    // --------------------------------------------------------------------------------------------

    private static String overviewPath(long jobId) {
        return "/jobs/checkpoints/" + jobId;
    }

    private static String historyPath(long jobId, String query) {
        return "/jobs/checkpoints/history/" + jobId + query;
    }

    private static JsonObject fetchOverview(int httpPort, long jobId) throws IOException {
        HttpResult result = httpGet(httpPort, overviewPath(jobId));
        Assertions.assertEquals(
                200,
                result.status,
                () -> "the checkpoint overview request must succeed: " + result);
        return parseObject(result, "checkpoint overview");
    }

    private static JsonArray fetchHistory(int httpPort, long jobId, String query)
            throws IOException {
        HttpResult result = httpGet(httpPort, historyPath(jobId, query));
        Assertions.assertEquals(
                200, result.status, () -> "the checkpoint history request must succeed: " + result);
        return parseArray(result, "checkpoint history");
    }

    private static JsonObject parseObject(HttpResult result, String what) {
        try {
            return Json.parse(result.body).asObject();
        } catch (RuntimeException e) {
            throw new AssertionError(
                    "the " + what + " response is not a JSON object: " + result, e);
        }
    }

    private static JsonArray parseArray(HttpResult result, String what) {
        try {
            return Json.parse(result.body).asArray();
        } catch (RuntimeException e) {
            throw new AssertionError("the " + what + " response is not a JSON array: " + result, e);
        }
    }

    private static HttpResult httpGet(int port, String path) throws IOException {
        HttpURLConnection connection = null;
        try {
            connection =
                    (HttpURLConnection) new URL("http://127.0.0.1:" + port + path).openConnection();
            connection.setRequestMethod("GET");
            connection.setConnectTimeout(HTTP_CONNECT_TIMEOUT_MILLIS);
            connection.setReadTimeout(HTTP_READ_TIMEOUT_MILLIS);
            connection.setRequestProperty("Accept", "application/json");
            int status = connection.getResponseCode();
            InputStream stream =
                    status >= HttpURLConnection.HTTP_BAD_REQUEST
                            ? connection.getErrorStream()
                            : connection.getInputStream();
            return new HttpResult(status, readAll(stream));
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    private static String readAll(InputStream stream) throws IOException {
        if (stream == null) {
            return "";
        }
        try (InputStream input = stream;
                ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[8192];
            int read;
            while ((read = input.read(buffer)) >= 0) {
                output.write(buffer, 0, read);
            }
            return new String(output.toByteArray(), StandardCharsets.UTF_8);
        }
    }

    private static void awaitHttpReady(int port) {
        Awaitility.await()
                .atMost(JETTY_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100L, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            HttpResult result = httpGet(port, "/overview");
                            Assertions.assertTrue(
                                    result.status > 0,
                                    "the REST endpoint on port " + port + " must answer");
                        });
    }

    private static int getAvailablePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static final class PipelineSnapshot {
        private final long triggered;
        private final long completed;
        private final long failed;
        private final long inProgress;
        private final List<Long> historyIds;
        private final long latestCompletedId;

        private PipelineSnapshot(
                long triggered,
                long completed,
                long failed,
                long inProgress,
                List<Long> historyIds,
                long latestCompletedId) {
            this.triggered = triggered;
            this.completed = completed;
            this.failed = failed;
            this.inProgress = inProgress;
            this.historyIds = Collections.unmodifiableList(new ArrayList<>(historyIds));
            this.latestCompletedId = latestCompletedId;
        }

        @Override
        public String toString() {
            return "PipelineSnapshot{"
                    + "triggered="
                    + triggered
                    + ", completed="
                    + completed
                    + ", failed="
                    + failed
                    + ", inProgress="
                    + inProgress
                    + ", latestCompletedId="
                    + latestCompletedId
                    + ", historyIds="
                    + historyIds
                    + '}';
        }
    }

    private static final class HttpResult {
        private final int status;
        private final String body;

        private HttpResult(int status, String body) {
            this.status = status;
            this.body = body;
        }

        @Override
        public String toString() {
            String printable = body == null ? "" : body;
            if (printable.length() > 500) {
                printable = printable.substring(0, 500) + "...";
            }
            return "HttpResult{status=" + status + ", body=" + printable + '}';
        }
    }

    /**
     * Reads the checkpoint overview on one master while the other master is lost. A read that
     * outlives the socket timeout, or a successful response that is not a well-formed overview, is
     * an anomaly: both mean an operator dashboard polling the cluster would fail or hang exactly
     * when the cluster is recovering. A transient connection/routing failure while ownership moves
     * is tolerated and only counted, because the member itself stays up and the endpoint has no
     * "retry later" envelope.
     */
    private static final class FailoverProbe {

        private final int httpPort;
        private final long jobId;
        private final AtomicBoolean running = new AtomicBoolean(false);
        private final AtomicBoolean readObservedDuringSwitch = new AtomicBoolean(false);
        private final AtomicInteger responses = new AtomicInteger();
        private final AtomicLong maxLatencyMillis = new AtomicLong();
        private final List<String> anomalies = new CopyOnWriteArrayList<>();
        private volatile long switchWindowStartNanos;
        private volatile long switchWindowEndNanos;
        private Thread thread;

        private FailoverProbe(int httpPort, long jobId) {
            this.httpPort = httpPort;
            this.jobId = jobId;
        }

        /**
         * Marks the start of the window in which the active master is lost. A read that overlaps
         * this window is the only evidence that the fixture exercised the read path during the
         * switch itself; reads issued after promotion would make the response count non-conclusive.
         */
        private void beginSwitchWindow() {
            switchWindowStartNanos = System.nanoTime();
        }

        /** Marks the end of the switch window, once the promoted master serves the cluster. */
        private void endSwitchWindow() {
            switchWindowEndNanos = System.nanoTime();
        }

        private boolean observedReadDuringSwitch() {
            return readObservedDuringSwitch.get();
        }

        private void start() {
            running.set(true);
            thread =
                    new Thread(
                            () -> {
                                while (running.get()) {
                                    probeOnce();
                                    try {
                                        Thread.sleep(PROBE_INTERVAL_MILLIS);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        return;
                                    }
                                }
                            },
                            "checkpoint-monitor-failover-probe");
            thread.setDaemon(true);
            thread.start();
        }

        private void probeOnce() {
            long requestStartedAt = System.nanoTime();
            try {
                long startedAt = System.currentTimeMillis();
                HttpResult result = httpGet(httpPort, overviewPath(jobId));
                long latency = System.currentTimeMillis() - startedAt;
                updateMaxLatency(latency);
                if (result.status != 200) {
                    return;
                }
                responses.incrementAndGet();
                try {
                    JsonObject overview = Json.parse(result.body).asObject();
                    if (!String.valueOf(jobId).equals(overview.getString("jobId", null))) {
                        anomalies.add("overview answered for another job: " + result);
                        return;
                    }
                    long generatedAt = overview.getLong("generatedAt", -1L);
                    if (generatedAt <= 0L) {
                        anomalies.add("overview lost its response timestamp: " + result);
                        return;
                    }
                    JsonValue pipelines = overview.get("pipelines");
                    if (pipelines != null && !pipelines.isNull()) {
                        for (JsonValue value : pipelines.asArray().values()) {
                            JsonObject counts = value.asObject().get("counts").asObject();
                            long triggered = counts.getLong("triggered", -1L);
                            long completed = counts.getLong("completed", -1L);
                            long failed = counts.getLong("failed", -1L);
                            if (triggered < 0L || completed < 0L || failed < 0L) {
                                anomalies.add("overview reported a negative counter: " + result);
                                return;
                            }
                            if (triggered < completed + failed) {
                                anomalies.add("overview reported desynced counters: " + result);
                                return;
                            }
                        }
                    }
                } catch (RuntimeException e) {
                    anomalies.add("overview was not a well-formed JSON object: " + result);
                }
            } catch (SocketTimeoutException e) {
                anomalies.add(
                        "checkpoint overview read on port "
                                + httpPort
                                + " did not complete within "
                                + HTTP_READ_TIMEOUT_MILLIS
                                + " ms while the master switched");
            } catch (IOException e) {
                // The member stays up but may briefly refuse or reset a read while ownership
                // moves; only a hang is an anomaly.
            } finally {
                recordSwitchOverlap(requestStartedAt, System.nanoTime());
            }
        }

        /**
         * Records whether this request was in flight at any point while the active master was being
         * lost. The interval is compared with the window because a request that starts before the
         * window opens and finishes after it closes still observed the switch.
         */
        private void recordSwitchOverlap(long requestStartedAtNanos, long requestFinishedAtNanos) {
            long windowStart = switchWindowStartNanos;
            if (windowStart == 0L) {
                return;
            }
            long windowEnd = switchWindowEndNanos;
            boolean startedBeforeWindowClosed =
                    windowEnd == 0L || requestStartedAtNanos <= windowEnd;
            if (startedBeforeWindowClosed && requestFinishedAtNanos >= windowStart) {
                readObservedDuringSwitch.set(true);
            }
        }

        private void stop() {
            running.set(false);
            Thread current = thread;
            if (current == null) {
                return;
            }
            // A read that is already in flight can take up to the socket read timeout. Wait for it
            // so the anomaly list is conclusive: a read that times out after the assertion would
            // otherwise stay invisible. A probe that still runs after that window is itself an
            // anomaly.
            long joinMillis = HTTP_READ_TIMEOUT_MILLIS + HTTP_CONNECT_TIMEOUT_MILLIS + 5_000L;
            try {
                current.join(joinMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (current.isAlive()) {
                anomalies.add(
                        "the probe did not finish its in-flight read within "
                                + joinMillis
                                + " ms while the master switched");
                current.interrupt();
            }
        }

        private void updateMaxLatency(long latency) {
            long previous;
            do {
                previous = maxLatencyMillis.get();
                if (latency <= previous) {
                    return;
                }
            } while (!maxLatencyMillis.compareAndSet(previous, latency));
        }

        private int getResponses() {
            return responses.get();
        }

        private long getMaxLatencyMillis() {
            return maxLatencyMillis.get();
        }

        private List<String> getAnomalies() {
            return anomalies;
        }
    }
}
