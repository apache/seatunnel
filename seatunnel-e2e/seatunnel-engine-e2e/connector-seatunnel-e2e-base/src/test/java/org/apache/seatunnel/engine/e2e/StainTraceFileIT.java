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
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.operation.TraceCaptureOperation;
import org.apache.seatunnel.engine.server.operation.TraceCaptureOperation.Command;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import lombok.extern.slf4j.Slf4j;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Guards the Zeta stain trace persistence contract: trace files are written only when both the
 * engine switch ({@code stain-trace-enabled}) and the per-job switch ({@code env.stain_trace}) are
 * on, and when they are on the documented OTLP JSON Lines layout is produced for the sampled rows
 * of a real job.
 *
 * <p><b>The contract.</b> The engine documents stain trace as double opt-in: {@code
 * stain-trace-file-base-path} and {@code stain-trace-enabled} are configured under {@code
 * seatunnel.engine} in {@code seatunnel.yaml}, and every job must additionally set {@code env {
 * stain_trace { enabled = true, sample_interval = N } }}. When both switches are on, the engine
 * samples one row per {@code sample_interval} records and writes one OTLP {@code
 * ExportTraceServiceRequest} line per sampled row to {@code
 * <stain-trace-file-base-path>/traces/<jobId>/<yyyy-MM-dd>/traces-<HH-mm-ss>-<uuid>.jsonl}. Every
 * such line carries the job id in the resource attributes, the scope name {@code
 * seatunnel.stain_trace}, a zero-extended 128 bit {@code traceId}, and one span event per pipeline
 * stage among the currently instrumented stages ({@code SOURCE_EMIT}, {@code QUEUE_IN}, {@code
 * QUEUE_OUT}, {@code TRANSFORM_IN}, {@code TRANSFORM_OUT}, {@code SINK_WRITE_DONE}).
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The trace file is consumed outside
 * the engine: {@code seatunnel-trace-analyzer} reads these JSON Lines and the trace UI resolves
 * task ids through {@code TraceTaskMappingService}. A regression in the sampling gate or in the
 * writer is silent - the job keeps running, nothing fails, and only the trace directory is empty or
 * malformed. The two gates fail in opposite directions: dropping the task-level check charges the
 * tracing overhead (payload allocation on every source record, one ring buffer event per sampled
 * row) to jobs that never asked for it, while ignoring the engine switch lets a copied job config
 * enable tracing on a cluster whose operator disabled it. Reading the job-level {@code
 * sample_interval} is equally load bearing: the engine default samples 1 of 100000 rows, so if the
 * per-job override regressed the bounded job in {@link
 * #testPerJobSampleIntervalOverridesEngineRate()} describes a few hundred rows, far below the
 * engine default of one sample per 100000 rows, and would produce no file at all. The whole path is
 * also configuration sensitive in a way unit tests cannot see: the tasks read the engine
 * configuration from {@code seatunnel.yaml} themselves ({@code TaskExecutionService}), so only an
 * E2E that enables tracing the documented way proves that the master's writer and the tasks'
 * sampler agree.
 *
 * <p><b>Why the existing coverage does not reach it.</b> The trace pipeline is covered only by unit
 * tests: {@code StainTraceSamplerTest} and {@code StainTraceBudgetTest} drive the sampler, {@code
 * StainTraceFlowTest} drives the collector and payload helpers, and {@code
 * JobEventLocalFileHandlerTest} drives the writer with hand-built events. None of them starts a
 * cluster or runs a job, so none of them proves that the job env block reaches {@code
 * SeaTunnelSourceCollector#taskEnvOption}, that a sampled row keeps its payload across the engine
 * queue and sink, that the event reaches the master's file handler, or that the documented
 * directory/file layout is what actually lands on disk. No E2E in this module enables stain trace
 * at all, and nothing pins the double switch in either direction.
 *
 * <p><b>Regression it catches.</b> The gate test runs with an engine sampling rate of 1, so a
 * dropped job-level gate shows up on the very first rows: the plain job in {@link
 * #testTraceFilesRequireEngineAndJobSwitches()} starts writing a trace directory of its own instead
 * of staying silent. If the engine gate is dropped, {@link
 * #testJobSwitchAloneDoesNotWriteTraceFiles()} writes a directory although {@code
 * stain-trace-enabled} is false. If the per-job {@code sample_interval} is ignored, {@link
 * #testPerJobSampleIntervalOverridesEngineRate()} sees no trace file for its bounded job, because
 * the engine default would sample none of its rows. If the payload is lost across the queue, the
 * file is missing {@code SINK_WRITE_DONE} (or all events) and the per-span stage assertions fail.
 * If the file layout, scope name, trace id format or job id attribute changes, the analyzer/trace
 * UI would no longer find the data and the assertions on the parsed lines fail.
 */
@Slf4j
public class StainTraceFileIT {

    /** Long-lived FakeSource -> Console pipeline with the task-level stain_trace block. */
    private static final String TRACE_JOB_CONF =
            "stain-trace/stream_fake_to_console_stain_trace.conf";

    /** The same pipeline without the task-level stain_trace block. */
    private static final String PLAIN_JOB_CONF = "stain-trace/stream_fake_to_console_plain.conf";

    /** A bounded few-hundred-row pipeline with the task-level stain_trace block. */
    private static final String BOUNDED_TRACE_JOB_CONF =
            "stain-trace/bounded_fake_to_console_stain_trace.conf";

    /** Bound for a job to reach RUNNING and complete its checkpoints. */
    private static final long STATE_TIMEOUT_SECONDS = 180L;

    /** Bound for the master to flush the first sampled trace lines to disk. */
    private static final long TRACE_TIMEOUT_SECONDS = 180L;

    /** How long the absence of a trace directory must hold after the job demonstrably ran. */
    private static final long ABSENCE_SETTLE_SECONDS = 4L;

    /** Bound for a submission or cancel RPC so a stalled reply cannot outlive the status wait. */
    private static final long JOB_CONTROL_TIMEOUT_SECONDS = 60L;

    /** Stages the engine currently instruments, per docs/en/engines/zeta/stain-trace.md. */
    private static final Set<String> DOCUMENTED_STAGES =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList(
                                    "SOURCE_EMIT",
                                    "QUEUE_IN",
                                    "QUEUE_OUT",
                                    "TRANSFORM_IN",
                                    "TRANSFORM_OUT",
                                    "SINK_WRITE_DONE")));

    private static final Pattern TRACE_ID_PATTERN = Pattern.compile("[0-9a-f]{32}");

    private static final Pattern SPAN_ID_PATTERN = Pattern.compile("[0-9a-f]{16}");

    private static final Pattern TRACE_FILE_NAME_PATTERN =
            Pattern.compile("traces-\\d{2}-\\d{2}-\\d{2}-[0-9a-f]{8}\\.jsonl");

    private static final Pattern DATE_DIRECTORY_PATTERN = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");

    /** Row count of {@link #BOUNDED_TRACE_JOB_CONF}; far below the engine default sample rate. */
    private static final int BOUNDED_JOB_ROWS = 3;

    private static final int PIPELINE_ID = 1;

    private static final int SLOT_NUM = 8;

    /** Force capture operations through the wire serializer to a separate worker. */
    @Test
    public void testOnDemandCaptureAcrossMembers() throws Exception {
        Path traceRoot = Files.createTempDirectory("seatunnel-trace-capture-");
        String previousConfig = installSeaTunnelConfig(traceRoot, true, 1);
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy traceJob = null;
        ClientJobProxy plainJob = null;
        try {
            SeaTunnelConfig config = newSeaTunnelConfig("StainTraceFileIT_capture");
            HttpConfig http = config.getEngineConfig().getHttpConfig();
            http.setEnabled(true);
            http.setEnableDynamicPort(true);
            http.setEnableBasicAuth(true);
            http.setBasicAuthUsername("capture");
            http.setBasicAuthPassword(UUID.randomUUID().toString());
            SeaTunnelConfig workerConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
            workerConfig
                    .getHazelcastConfig()
                    .setClusterName(config.getHazelcastConfig().getClusterName());
            master = SeaTunnelServerStarter.createMasterHazelcastInstance(config);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            engineClient = new SeaTunnelClient(newClientConfig(config));
            Common.setDeployMode(DeployMode.CLIENT);
            JobConfig captureJob = new JobConfig();
            captureJob.setName("capture-enabled");
            ClientJobExecutionEnvironment environment =
                    engineClient.createExecutionContext(
                            TestUtils.getResource(TRACE_JOB_CONF), captureJob, config);
            long traceJobId = Long.parseLong(captureJob.getJobContext().getJobId());
            SeaTunnelServer workerServer =
                    worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            // Different HTTP members must agree on order even when their timestamps tie or skew.
            long earlyStart = TraceCaptureOperation.nextControlVersion(master);
            long emptyStop = TraceCaptureOperation.nextControlVersion(worker);
            Assertions.assertTrue(emptyStop > earlyStart);
            long issuedAt = worker.getCluster().getClusterTime();
            Assertions.assertNull(
                    workerServer
                            .getTaskExecutionService()
                            .traceCapture(traceJobId, Command.STOP, issuedAt, emptyStop));
            traceJob = submit(environment);
            awaitJobStatus(traceJob, JobStatus.RUNNING, "capture job");
            awaitSinkWrites(engineClient.createJobClient(), traceJobId, "capture job");
            SeaTunnelServer server =
                    master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            String base =
                    "http://127.0.0.1:"
                            + server.getHttpPort()
                            + http.getContextPath()
                            + "/trace/capture/";
            String url = base + traceJobId;
            Assertions.assertEquals(
                    "IDLE", requestCapture(url, http, null).getString("status", ""));
            HttpURLConnection anonymous = (HttpURLConnection) new URL(url).openConnection();
            try {
                anonymous.setConnectTimeout(5000);
                anonymous.setReadTimeout(5000);
                Assertions.assertEquals(401, anonymous.getResponseCode());
            } finally {
                anonymous.disconnect();
            }
            // The worker had no tasks at STOP. A delayed START with a newer clock reading,
            // or a duplicate at the same version, must not attach to the newly deployed tasks.
            workerServer
                    .getTaskExecutionService()
                    .traceCapture(traceJobId, Command.START, issuedAt + 1, earlyStart);
            workerServer
                    .getTaskExecutionService()
                    .traceCapture(traceJobId, Command.START, issuedAt, emptyStop);
            Assertions.assertEquals(
                    "IDLE", requestCapture(url, http, null).getString("status", ""));

            long delayedStart = master.getCluster().getClusterTime() - 1;
            long delayedVersion = TraceCaptureOperation.nextControlVersion(worker);
            Assertions.assertEquals(
                    "IDLE", requestCapture(url, http, "stop").getString("status", ""));
            workerServer
                    .getTaskExecutionService()
                    .traceCapture(traceJobId, Command.START, delayedStart, delayedVersion);
            Assertions.assertEquals(
                    "IDLE", requestCapture(url, http, null).getString("status", ""));

            JsonObject started = requestCapture(url, http, "start");
            Assertions.assertEquals("ACTIVE", started.getString("status", ""));
            Assertions.assertEquals(
                    started.get("startTime"), requestCapture(url, http, "start").get("startTime"));
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                JsonArray rows =
                                        requestCapture(url, http, null).get("samples").asArray();
                                Set<String> sources = new HashSet<>();
                                Set<String> sinks = new HashSet<>();
                                for (int i = 0; i < rows.size(); i++) {
                                    JsonObject sample = rows.get(i).asObject();
                                    String trace = sample.getString("traceId", "");
                                    JsonObject fields = sample.get("fields").asObject();
                                    Assertions.assertNull(fields.get("age"));
                                    if ("SOURCE".equals(sample.getString("stage", ""))) {
                                        Assertions.assertEquals(
                                                "***", fields.getString("name", ""));
                                        Assertions.assertNotNull(fields.get("id"));
                                        sources.add(trace);
                                    } else if (sample.getString("stage", "")
                                            .startsWith("SINK_IN:")) {
                                        Assertions.assertEquals(
                                                "***", fields.getString("name", ""));
                                        Assertions.assertNotNull(fields.get("id"));
                                        sinks.add(trace);
                                    }
                                }
                                Assertions.assertTrue(sources.size() <= 5);
                                Assertions.assertFalse(Collections.disjoint(sources, sinks));
                            });
            long beforeStop = TraceCaptureOperation.nextControlVersion(master);
            Assertions.assertEquals(
                    "STOPPED", requestCapture(url, http, "stop").getString("status", ""));
            Assertions.assertEquals(
                    "STOPPED", requestCapture(url, http, null).getString("status", ""));

            workerServer
                    .getTaskExecutionService()
                    .traceCapture(
                            traceJobId, Command.START, started.getLong("startTime", 0), beforeStop);
            Assertions.assertEquals(
                    "STOPPED", requestCapture(url, http, null).getString("status", ""));
            JsonObject restarted = requestCapture(url, http, "start");
            Assertions.assertEquals("ACTIVE", restarted.getString("status", ""));
            Assertions.assertTrue(
                    restarted.getLong("startTime", 0) > started.getLong("startTime", 0));
            cancelWithDeadline(traceJob);
            awaitJobStatus(traceJob, JobStatus.CANCELED, "capture job");
            plainJob = submit(engineClient, config, PLAIN_JOB_CONF, "capture-disabled");
            long plainJobId = plainJob.getJobId();
            awaitJobStatus(plainJob, JobStatus.RUNNING, "plain job");
            awaitSinkWrites(engineClient.createJobClient(), plainJobId, "plain job");
            Assertions.assertEquals(
                    "DISABLED",
                    requestCapture(base + plainJobId, http, "start").getString("status", ""));
        } finally {
            restoreSeaTunnelConfig(previousConfig);
            cancelQuietly(traceJob);
            cancelQuietly(plainJob);
            closeQuietly(engineClient);
            shutdownQuietly(worker);
            shutdownQuietly(master);
            deleteRecursively(traceRoot);
        }
    }

    @Test
    public void testTraceFilesRequireEngineAndJobSwitches() throws Exception {
        Path traceRoot = Files.createTempDirectory("seatunnel-stain-trace-both-on-");
        // Sampling rate 1: a dropped job-level gate is visible on the very first rows instead of
        // depending on the engine default of one sample per 100000 rows.
        String previousConfig = installSeaTunnelConfig(traceRoot, true, 1);
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy traceJob = null;
        ClientJobProxy plainJob = null;
        try {
            SeaTunnelConfig config = newSeaTunnelConfig("StainTraceFileIT_both_on");
            node = SeaTunnelServerStarter.createHazelcastInstance(config);
            engineClient = new SeaTunnelClient(newClientConfig(config));
            Common.setDeployMode(DeployMode.CLIENT);
            JobClient jobClient = engineClient.createJobClient();

            traceJob = submit(engineClient, config, TRACE_JOB_CONF, "stain-trace-opt-in-on");
            long traceJobId = traceJob.getJobId();
            awaitJobStatus(traceJob, JobStatus.RUNNING, "trace-enabled job");

            List<String> lines = awaitTraceLines(traceRoot, traceJobId);
            assertTraceContract(traceRoot, traceJobId, lines);

            // Stop the traced job before the plain one starts, so its (sampled) rows cannot be
            // confused with a leak of the plain job's rows into the trace directory. Cancelling
            // must not remove the files it already produced.
            cancelWithDeadline(traceJob);
            awaitJobStatus(traceJob, JobStatus.CANCELED, "trace-enabled job");
            Assertions.assertFalse(
                    traceFiles(traceRoot, traceJobId).isEmpty(),
                    "Cancelling the job must leave the trace files it already wrote in place");

            // The same pipeline without the task-level block must not produce traces, even though
            // the engine switch is on and the engine sampling rate is 1 for this cluster: a
            // dropped job-level gate would write a file on the very first rows.
            plainJob = submit(engineClient, config, PLAIN_JOB_CONF, "stain-trace-opt-in-off");
            long plainJobId = plainJob.getJobId();
            awaitJobStatus(plainJob, JobStatus.RUNNING, "plain job");
            awaitCompletedCheckpoints(jobClient, plainJobId, "plain job");
            // A completed checkpoint barrier alone does not prove that rows reached the sink, so
            // the absence assertion is gated on a positive sink write count.
            awaitSinkWrites(jobClient, plainJobId, "plain job");
            assertNoTraceDirectory(traceRoot, plainJobId);
        } finally {
            // The property is JVM-wide: restore it before the slow RPC cleanup, so a stalled
            // cancel can never leave it pointing at this test's temporary configuration file.
            restoreSeaTunnelConfig(previousConfig);
            cancelQuietly(traceJob);
            cancelQuietly(plainJob);
            closeQuietly(engineClient);
            shutdownQuietly(node);
            deleteRecursively(traceRoot);
        }
    }

    @Test
    public void testJobSwitchAloneDoesNotWriteTraceFiles() throws Exception {
        Path traceRoot = Files.createTempDirectory("seatunnel-stain-trace-engine-off-");
        // The file base path is configured (so the master would install the writer handler) while
        // the engine switch is off: the job-level switch alone must not enable tracing.
        String previousConfig = installSeaTunnelConfig(traceRoot, false, 1);
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        try {
            SeaTunnelConfig config = newSeaTunnelConfig("StainTraceFileIT_engine_off");
            node = SeaTunnelServerStarter.createHazelcastInstance(config);
            engineClient = new SeaTunnelClient(newClientConfig(config));
            Common.setDeployMode(DeployMode.CLIENT);
            JobClient jobClient = engineClient.createJobClient();

            job = submit(engineClient, config, TRACE_JOB_CONF, "stain-trace-engine-off");
            long jobId = job.getJobId();
            awaitJobStatus(job, JobStatus.RUNNING, "job with tracing requested");
            awaitCompletedCheckpoints(jobClient, jobId, "job with tracing requested");
            awaitSinkWrites(jobClient, jobId, "job with tracing requested");
            assertNoTraceDirectory(traceRoot, jobId);
        } finally {
            restoreSeaTunnelConfig(previousConfig);
            cancelQuietly(job);
            closeQuietly(engineClient);
            shutdownQuietly(node);
            deleteRecursively(traceRoot);
        }
    }

    @Test
    public void testPerJobSampleIntervalOverridesEngineRate() throws Exception {
        Path traceRoot = Files.createTempDirectory("seatunnel-stain-trace-sample-override-");
        // The engine samples 1 of every 100000 rows; this bounded job reads only three rows, so a
        // trace file can only appear when its task-level sample_interval = 1 is applied.
        String previousConfig = installSeaTunnelConfig(traceRoot, true, 100000);
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        try {
            SeaTunnelConfig config = newSeaTunnelConfig("StainTraceFileIT_sample_override");
            node = SeaTunnelServerStarter.createHazelcastInstance(config);
            engineClient = new SeaTunnelClient(newClientConfig(config));
            Common.setDeployMode(DeployMode.CLIENT);

            job =
                    submit(
                            engineClient,
                            config,
                            BOUNDED_TRACE_JOB_CONF,
                            "stain-trace-sample-override");
            long jobId = job.getJobId();
            awaitJobStatus(job, JobStatus.RUNNING, "bounded trace job");

            // sample_interval = 1 must sample every row of the bounded job. Waiting for one line
            // would still pass when two of the three rows were dropped, so wait for all three
            // distinct traces and assert the exact count.
            List<String> lines = awaitDistinctTraceCount(traceRoot, jobId, BOUNDED_JOB_ROWS);
            Assertions.assertEquals(
                    BOUNDED_JOB_ROWS,
                    traceIdsOf(lines).size(),
                    "sample_interval = 1 must produce one trace per bounded row, but got "
                            + traceIdsOf(lines));
            Assertions.assertTrue(
                    lines.size() <= BOUNDED_JOB_ROWS,
                    "A bounded job must not produce more trace lines than it read rows, but got "
                            + lines.size());
            assertTraceContract(traceRoot, jobId, lines);
        } finally {
            restoreSeaTunnelConfig(previousConfig);
            cancelQuietly(job);
            closeQuietly(engineClient);
            shutdownQuietly(node);
            deleteRecursively(traceRoot);
        }
    }

    // ---------------------------------------------------------------------------------------
    // Trace file parsing and contract assertions
    // ---------------------------------------------------------------------------------------

    /**
     * Waits until the master flushed at least one trace line for {@code jobId} and returns all
     * non-blank lines found under the job's trace directory.
     */
    private static List<String> awaitTraceLines(Path traceRoot, long jobId) {
        AtomicReference<List<String>> collected = new AtomicReference<>();
        Awaitility.await()
                .atMost(TRACE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            List<String> lines = readTraceLines(traceRoot, jobId);
                            Assertions.assertFalse(
                                    lines.isEmpty(),
                                    "No stain trace line was flushed for job "
                                            + jobId
                                            + " under "
                                            + traceRoot);
                            collected.set(lines);
                        });
        return collected.get();
    }

    /**
     * Waits until the trace directory holds at least {@code expectedTraces} distinct trace ids, so
     * a bounded job that samples every row is not accepted on a single flushed line.
     */
    private static List<String> awaitDistinctTraceCount(
            Path traceRoot, long jobId, int expectedTraces) {
        AtomicReference<List<String>> collected = new AtomicReference<>();
        Awaitility.await()
                .atMost(TRACE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            List<String> lines = readTraceLines(traceRoot, jobId);
                            Set<String> traceIds = traceIdsOf(lines);
                            Assertions.assertTrue(
                                    traceIds.size() >= expectedTraces,
                                    "Expected at least "
                                            + expectedTraces
                                            + " distinct traces for job "
                                            + jobId
                                            + ", but found "
                                            + traceIds);
                            collected.set(lines);
                        });
        return collected.get();
    }

    /** Returns the span trace ids of the flushed lines, one id per sampled row. */
    private static Set<String> traceIdsOf(List<String> lines) {
        Set<String> traceIds = new HashSet<>();
        for (String line : lines) {
            Map<String, Object> root = JsonUtils.toMap(JsonUtils.parseObject(line));
            List<Map<String, Object>> resourceSpans = listOf(root, "resourceSpans");
            if (resourceSpans == null || resourceSpans.isEmpty()) {
                continue;
            }
            List<Map<String, Object>> scopeSpans = listOf(resourceSpans.get(0), "scopeSpans");
            if (scopeSpans == null || scopeSpans.isEmpty()) {
                continue;
            }
            List<Map<String, Object>> spans = listOf(scopeSpans.get(0), "spans");
            if (spans == null || spans.isEmpty()) {
                continue;
            }
            traceIds.add(String.valueOf(spans.get(0).get("traceId")));
        }
        return traceIds;
    }

    private static void assertTraceContract(Path traceRoot, long jobId, List<String> lines) {
        Path jobTraceDirectory = traceRoot.resolve("traces").resolve(String.valueOf(jobId));
        Assertions.assertTrue(
                Files.isDirectory(jobTraceDirectory),
                "Trace files must live under <base>/traces/<jobId>/, but "
                        + jobTraceDirectory
                        + " is not a directory");
        for (Path dateDirectory : childDirectories(jobTraceDirectory)) {
            Assertions.assertTrue(
                    DATE_DIRECTORY_PATTERN
                            .matcher(dateDirectory.getFileName().toString())
                            .matches(),
                    "The job trace directory must be split by yyyy-MM-dd, but found "
                            + dateDirectory);
        }
        List<Path> files = traceFiles(traceRoot, jobId);
        Assertions.assertFalse(files.isEmpty(), "The trace-enabled job must have trace files");
        for (Path file : files) {
            Assertions.assertTrue(
                    TRACE_FILE_NAME_PATTERN.matcher(file.getFileName().toString()).matches(),
                    "Unexpected trace file name: " + file.getFileName());
        }

        Set<String> traceIds = new HashSet<>();
        boolean sourceAndSinkOnOneSpan = false;
        for (String line : lines) {
            Map<String, Object> root = JsonUtils.toMap(JsonUtils.parseObject(line));
            List<Map<String, Object>> resourceSpans = listOf(root, "resourceSpans");
            Assertions.assertEquals(
                    1, resourceSpans.size(), "Each line must hold exactly one resource span");
            Map<String, Object> resource = mapOf(resourceSpans.get(0), "resource");
            List<Map<String, Object>> resourceAttributes = listOf(resource, "attributes");
            Assertions.assertEquals(
                    "seatunnel",
                    attributeValue(resourceAttributes, "service.name"),
                    "The trace resource must name the seatunnel service");
            Assertions.assertEquals(
                    String.valueOf(jobId),
                    attributeValue(resourceAttributes, "seatunnel.job_id"),
                    "A trace file must only contain spans of the job it is filed under");

            List<Map<String, Object>> scopeSpans = listOf(resourceSpans.get(0), "scopeSpans");
            Assertions.assertEquals(
                    1, scopeSpans.size(), "Each line must hold exactly one scope span");
            Map<String, Object> scope = mapOf(scopeSpans.get(0), "scope");
            Assertions.assertEquals(
                    "seatunnel.stain_trace",
                    scope.get("name"),
                    "The analyzer resolves traces by the fixed seatunnel.stain_trace scope");

            List<Map<String, Object>> spans = listOf(scopeSpans.get(0), "spans");
            Assertions.assertEquals(1, spans.size(), "Each sampled row must produce one span");
            Map<String, Object> span = spans.get(0);
            Assertions.assertEquals("seatunnel.record", span.get("name"));
            String traceId = String.valueOf(span.get("traceId"));
            Assertions.assertTrue(
                    TRACE_ID_PATTERN.matcher(traceId).matches(),
                    "traceId must be a zero-extended 128 bit hex id, but was " + traceId);
            Assertions.assertTrue(
                    traceIds.add(traceId),
                    "Each sampled row must have its own trace, but " + traceId + " was repeated");
            Assertions.assertTrue(
                    SPAN_ID_PATTERN.matcher(String.valueOf(span.get("spanId"))).matches(),
                    "spanId must be a 64 bit hex id");
            long startNanos = Long.parseLong(String.valueOf(span.get("startTimeUnixNano")));
            long endNanos = Long.parseLong(String.valueOf(span.get("endTimeUnixNano")));
            Assertions.assertTrue(
                    endNanos >= startNanos, "The span end must not precede its start: " + line);

            List<Map<String, Object>> events = listOf(span, "events");
            Assertions.assertFalse(
                    events.isEmpty(), "A traced row must carry its pipeline stage events");
            Set<String> spanStages = new HashSet<>();
            long previousStageNanos = Long.MIN_VALUE;
            for (Map<String, Object> event : events) {
                String stage = String.valueOf(event.get("name"));
                Assertions.assertTrue(
                        DOCUMENTED_STAGES.contains(stage),
                        "Trace stage "
                                + stage
                                + " is not one of the documented instrumented stages "
                                + DOCUMENTED_STAGES);
                long stageNanos = Long.parseLong(String.valueOf(event.get("timeUnixNano")));
                Assertions.assertTrue(
                        stageNanos >= previousStageNanos,
                        "Stage events must be ordered by their timestamps, but "
                                + stage
                                + " went backwards: "
                                + line);
                previousStageNanos = stageNanos;
                List<Map<String, Object>> attributes = listOf(event, "attributes");
                Assertions.assertNotNull(
                        attributeValue(attributes, "seatunnel.stage_code"),
                        "Every stage event must carry seatunnel.stage_code");
                Assertions.assertNotNull(
                        attributeValue(attributes, "seatunnel.task_id"),
                        "Every stage event must carry seatunnel.task_id");
                spanStages.add(stage);
            }
            // Stages are collected per span: a source-only span and an unrelated sink-only span
            // must not satisfy the queue-crossing contract together.
            if (spanStages.contains("SOURCE_EMIT") && spanStages.contains("SINK_WRITE_DONE")) {
                sourceAndSinkOnOneSpan = true;
            }
        }

        Assertions.assertTrue(
                sourceAndSinkOnOneSpan,
                "At least one span must connect the source and the sink, which proves the payload"
                        + " survived the engine queue, but no single trace carried both"
                        + " SOURCE_EMIT and SINK_WRITE_DONE: "
                        + lines);
    }

    private static void assertNoTraceDirectory(Path traceRoot, long jobId) {
        Path jobTraceDirectory = traceRoot.resolve("traces").resolve(String.valueOf(jobId));
        Awaitility.await()
                .pollDelay(ABSENCE_SETTLE_SECONDS, TimeUnit.SECONDS)
                .atMost(ABSENCE_SETTLE_SECONDS + 2L, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        Files.exists(jobTraceDirectory),
                                        "Job "
                                                + jobId
                                                + " did not enable tracing, but the master wrote "
                                                + jobTraceDirectory));
    }

    /**
     * Returns the complete lines of all trace files. The engine may still be writing the last line,
     * so text after the last line break is left for the next read.
     */
    private static List<String> readTraceLines(Path traceRoot, long jobId) throws IOException {
        List<String> lines = new ArrayList<>();
        for (Path file : traceFiles(traceRoot, jobId)) {
            String content = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
            String completeLines = content.substring(0, content.lastIndexOf('\n') + 1);
            for (String line : completeLines.split("\\R")) {
                if (!line.trim().isEmpty()) {
                    lines.add(line);
                }
            }
        }
        return lines;
    }

    private static List<Path> traceFiles(Path traceRoot, long jobId) {
        Path jobTraceDirectory = traceRoot.resolve("traces").resolve(String.valueOf(jobId));
        if (!Files.isDirectory(jobTraceDirectory)) {
            return Collections.emptyList();
        }
        try (Stream<Path> stream = Files.walk(jobTraceDirectory)) {
            return stream.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".jsonl"))
                    .collect(Collectors.toList());
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Failed to list trace files under " + jobTraceDirectory, e);
        }
    }

    private static List<Path> childDirectories(Path directory) {
        try (Stream<Path> stream = Files.list(directory)) {
            return stream.filter(Files::isDirectory).collect(Collectors.toList());
        } catch (IOException e) {
            throw new IllegalStateException("Failed to list " + directory, e);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> listOf(Map<String, Object> parent, String key) {
        return (List<Map<String, Object>>) parent.get(key);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> mapOf(Map<String, Object> parent, String key) {
        return (Map<String, Object>) parent.get(key);
    }

    @SuppressWarnings("unchecked")
    private static Object attributeValue(List<Map<String, Object>> attributes, String key) {
        for (Map<String, Object> attribute : attributes) {
            if (!key.equals(attribute.get("key"))) {
                continue;
            }
            Map<String, Object> value = (Map<String, Object>) attribute.get("value");
            return value == null || value.isEmpty() ? null : value.values().iterator().next();
        }
        return null;
    }

    // ---------------------------------------------------------------------------------------
    // Cluster and job plumbing
    // ---------------------------------------------------------------------------------------

    /**
     * Writes a {@code seatunnel.yaml} with the trace switches set the documented way and points
     * {@code ConfigProvider} at it through {@code -Dseatunnel.config}, because the task side
     * reloads the engine configuration from that file ({@code TaskExecutionService}) instead of
     * reusing the in-memory {@code SeaTunnelConfig} of the master.
     *
     * @return the previous value of the system property, to be restored by the caller
     */
    private static String installSeaTunnelConfig(
            Path traceRoot, boolean traceEnabled, int sampleRate) throws IOException {
        Path configFile = Files.createDirectories(traceRoot.resolve("conf"));
        Path seatunnelYaml = configFile.resolve("seatunnel.yaml");
        StringBuilder yaml = new StringBuilder();
        yaml.append("seatunnel:\n")
                .append("  engine:\n")
                .append("    history-job-expire-minutes: 1\n")
                .append("    backup-count: 1\n")
                .append("    slot-service:\n")
                .append("      dynamic-slot: false\n")
                .append("      slot-num: ")
                .append(SLOT_NUM)
                .append("\n")
                .append("    checkpoint:\n")
                .append("      interval: 30000\n")
                .append("      timeout: 60000\n")
                .append("      storage:\n")
                .append("        type: localfile\n")
                .append("        max-retained: 3\n")
                .append("        plugin-config:\n")
                .append("          namespace: ")
                .append(traceRoot.resolve("checkpoint"))
                .append("\n")
                .append("    http:\n")
                .append("      enable-http: false\n")
                .append("    stain-trace-enabled: ")
                .append(traceEnabled)
                .append("\n")
                .append("    stain-trace-file-base-path: ")
                .append(traceRoot)
                .append("\n")
                .append("    stain-trace-sample-rate: ")
                .append(sampleRate)
                .append("\n")
                .append("    stain-trace-file-flush-interval-seconds: 1\n")
                .append("    stain-trace-max-traces-per-second-per-worker: 200\n");
        Files.write(seatunnelYaml, yaml.toString().getBytes(StandardCharsets.UTF_8));

        String previous = System.getProperty("seatunnel.config");
        System.setProperty("seatunnel.config", seatunnelYaml.toString());
        return previous;
    }

    private static void restoreSeaTunnelConfig(String previous) {
        if (previous == null) {
            System.clearProperty("seatunnel.config");
        } else {
            System.setProperty("seatunnel.config", previous);
        }
    }

    private static JsonObject requestCapture(String url, HttpConfig config, String action)
            throws IOException {
        HttpURLConnection connection =
                (HttpURLConnection)
                        new URL(url + (action == null ? "" : "?action=" + action)).openConnection();
        try {
            connection.setRequestMethod(action == null ? "GET" : "POST");
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(15000);
            String credentials =
                    config.getBasicAuthUsername() + ":" + config.getBasicAuthPassword();
            connection.setRequestProperty(
                    "Authorization",
                    "Basic "
                            + Base64.getEncoder()
                                    .encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
            Assertions.assertEquals(200, connection.getResponseCode());
            Assertions.assertEquals("no-store", connection.getHeaderField("Cache-Control"));
            try (BufferedReader reader =
                    new BufferedReader(
                            new InputStreamReader(
                                    connection.getInputStream(), StandardCharsets.UTF_8))) {
                JsonObject response =
                        Json.parse(reader.lines().collect(Collectors.joining())).asObject();
                Assertions.assertFalse(response.getBoolean("partial", true));
                return response.get("workers")
                        .asArray()
                        .get(0)
                        .asObject()
                        .get("capture")
                        .asObject();
            }
        } finally {
            connection.disconnect();
        }
    }

    private static SeaTunnelConfig newSeaTunnelConfig(String clusterNameSuffix) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(TestUtils.getClusterName(clusterNameSuffix));
        return config;
    }

    private static ClientConfig newClientConfig(SeaTunnelConfig config) {
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(config.getHazelcastConfig().getClusterName());
        return clientConfig;
    }

    private static ClientJobProxy submit(
            SeaTunnelClient engineClient, SeaTunnelConfig config, String confFile, String jobName)
            throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobExecutionEnvironment environment =
                engineClient.createExecutionContext(
                        TestUtils.getResource(confFile), jobConfig, config);
        return submit(environment);
    }

    private static ClientJobProxy submit(ClientJobExecutionEnvironment environment)
            throws Exception {
        // execute() joins the master, so the submission itself gets a fixture-owned deadline.
        ExecutorService executor = controlExecutor();
        try {
            Future<ClientJobProxy> submission = executor.submit(environment::execute);
            return submission.get(JOB_CONTROL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Waits until the job reports a positive sink write count. Two completed checkpoints only prove
     * that the barriers advanced; the absence of trace files is only meaningful once rows really
     * reached the sink.
     */
    private static void awaitSinkWrites(JobClient jobClient, long jobId, String description) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            long writes = sinkWriteCount(jobClient, jobId);
                            Assertions.assertTrue(
                                    writes > 0L,
                                    description
                                            + " must write rows to its sink before the trace"
                                            + " absence is asserted, but SinkWriteCount was "
                                            + writes);
                        });
    }

    /** Sums {@code SinkWriteCount} over the job's sink tasks; unreadable metrics count as zero. */
    private static long sinkWriteCount(JobClient jobClient, long jobId) {
        try {
            Map<String, Object> root =
                    JsonUtils.toMap(JsonUtils.parseObject(jobClient.getJobMetrics(jobId)));
            Object raw = root.get("SinkWriteCount");
            if (!(raw instanceof List)) {
                return 0L;
            }
            long total = 0L;
            for (Object entry : (List<?>) raw) {
                if (!(entry instanceof Map)) {
                    continue;
                }
                Object value = ((Map<?, ?>) entry).get("value");
                if (value instanceof Number) {
                    total += ((Number) value).longValue();
                }
            }
            return total;
        } catch (Exception e) {
            log.debug("Job metrics of job {} are not readable yet", jobId, e);
            return 0L;
        }
    }

    /**
     * Cancels a job with a fixture-owned deadline. {@link ClientJobProxy#cancelJob()} joins the
     * coordinator RPC, so a stalled reply would otherwise hold the cleanup before the remaining
     * resources are attempted.
     */
    private static void cancelWithDeadline(ClientJobProxy job) throws Exception {
        ExecutorService executor = controlExecutor();
        try {
            Future<?> cancel = executor.submit(job::cancelJob);
            cancel.get(JOB_CONTROL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expected, String description) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        job.getJobStatus(),
                                        description + " must reach " + expected));
    }

    /**
     * Waits until the job wrote two completed periodic checkpoints. A completed checkpoint means
     * the source emitted and the sink consumed a full checkpoint interval, i.e. the job really
     * pushed rows through the engine while the absence of trace files is asserted.
     */
    private static void awaitCompletedCheckpoints(
            JobClient jobClient, long jobId, String description) {
        AtomicReference<Long> firstCheckpoint = new AtomicReference<>(-1L);
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            long latest = latestCheckpointId(jobClient, jobId);
                            Assertions.assertTrue(
                                    latest >= 0L, description + " has no completed checkpoint yet");
                            if (firstCheckpoint.get() < 0L) {
                                firstCheckpoint.set(latest);
                            }
                            Assertions.assertTrue(
                                    latest > firstCheckpoint.get(),
                                    description
                                            + " must complete a second checkpoint so the observed"
                                            + " run covers a full data path, but the latest is "
                                            + latest);
                        });
    }

    private static long latestCheckpointId(JobClient jobClient, long jobId) {
        long latest = -1L;
        try {
            List<JobPipelineCheckpointData> checkpoints =
                    jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT);
            for (JobPipelineCheckpointData data : checkpoints) {
                if (data.getPipelineId() == PIPELINE_ID) {
                    latest = Math.max(latest, data.getCheckpointId());
                }
            }
        } catch (Exception e) {
            // The job may not be known to the master yet on the first poll.
            log.debug("Checkpoint data of job {} is not readable yet", jobId, e);
        }
        return latest;
    }

    private static void cancelQuietly(ClientJobProxy job) {
        if (job == null) {
            return;
        }
        try {
            if (!isEndState(job)) {
                cancelWithDeadline(job);
            }
        } catch (Exception e) {
            log.warn("Failed to cancel job {}", job.getJobId(), e);
        }
    }

    /**
     * Reads the job status with a fixture-owned deadline. {@link ClientJobProxy#getJobStatus()}
     * asks the master synchronously, so an unbounded read in the teardown path could hold the test
     * before the bounded cancel, the client close and the member shutdowns behind it. A read that
     * fails or times out reports a non-end state, so the bounded cancel is still attempted.
     */
    private static boolean isEndState(ClientJobProxy job) {
        ExecutorService executor = controlExecutor();
        try {
            Future<JobStatus> status = executor.submit(job::getJobStatus);
            JobStatus value = status.get(JOB_CONTROL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return value == null || value.isEndState();
        } catch (Exception e) {
            // The status read itself can fail or time out while the master is busy; the bounded
            // cancel below is still worth attempting.
            return false;
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Runs one blocking engine RPC on a fixture-owned helper thread. The thread is a daemon so a
     * call that does not return after its deadline cannot keep the test JVM alive, and every call
     * owns its helper, which is shut down afterwards.
     */
    private static ExecutorService controlExecutor() {
        return Executors.newSingleThreadExecutor(
                runnable -> {
                    Thread thread = new Thread(runnable, "stain-trace-fixture-rpc");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    private static void closeQuietly(SeaTunnelClient client) {
        if (client == null) {
            return;
        }
        try {
            client.close();
        } catch (Exception e) {
            log.warn("Failed to close the SeaTunnel client", e);
        }
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            node.shutdown();
        } catch (Exception e) {
            log.warn("Failed to shut down the test node", e);
        }
    }

    private static void deleteRecursively(Path directory) {
        if (directory == null || !Files.exists(directory)) {
            return;
        }
        try (Stream<Path> stream = Files.walk(directory)) {
            List<Path> paths =
                    stream.sorted(Comparator.reverseOrder()).collect(Collectors.toList());
            for (Path path : paths) {
                Files.deleteIfExists(path);
            }
        } catch (IOException e) {
            log.warn("Failed to delete the test trace directory {}", directory, e);
        }
    }
}
