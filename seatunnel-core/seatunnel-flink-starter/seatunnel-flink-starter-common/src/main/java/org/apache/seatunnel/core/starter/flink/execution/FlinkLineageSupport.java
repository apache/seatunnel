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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.lineage.LineageConfig;
import org.apache.seatunnel.lineage.LineageDataset;
import org.apache.seatunnel.lineage.LineageEvent;
import org.apache.seatunnel.lineage.LineageEventType;
import org.apache.seatunnel.lineage.LineageOutputStatistics;
import org.apache.seatunnel.lineage.LineageRunIds;
import org.apache.seatunnel.lineage.LineageRuntime;
import org.apache.seatunnel.lineage.flink.FlinkClusterOptions;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The version-agnostic half of the Flink lineage integration.
 *
 * <p>Everything here compiles against Flink 1.15. The one step that cannot — building and
 * registering a {@code JobStatusHook}, which is a 1.16+ API — lives behind {@link
 * FlinkLineageHooks}, whose per-version copy decides whether lineage is available at all.
 */
public final class FlinkLineageSupport {
    private static final Logger LOGGER = LoggerFactory.getLogger(FlinkLineageSupport.class);

    /**
     * Binary name of the hook implementation the JobManager must be able to load.
     *
     * <p>A literal rather than {@code LineageJobStatusHook.class.getName()}: that class implements
     * a Flink 1.16+ interface, so this module cannot resolve it. {@code FlinkLineageHookNamingTest}
     * in the 1.20 starter asserts the two still agree.
     */
    static final String HOOK_HANDLER_CLASS =
            "org.apache.seatunnel.lineage.flink.LineageJobStatusHook";

    /** The artifact that carries the hook class into a Flink cluster's lib/ directory. */
    private static final String HOOK_ARTIFACT = "seatunnel-lineage-flink-<version>-shaded.jar";

    private FlinkLineageSupport() {}

    /**
     * Returns whether this starter exposes the status-hook API used by lineage.
     *
     * <p>The capability check keeps the common starter compatible with Flink 1.13 and 1.15, where
     * the lineage integration must remain inactive.
     */
    public static boolean isSupported() {
        return FlinkLineageHooks.isSupported();
    }

    /** Resolves lineage configuration using the Flink cluster configuration and process env. */
    public static LineageConfig resolveConfig(Map<String, ?> jobOptions) {
        return resolveConfig(jobOptions, FlinkClusterOptions.load(), System.getenv());
    }

    /**
     * Resolves lineage configuration without parsing inactive options.
     *
     * <p>Flink reporting stays off unless the job {@code env} block explicitly enables it,
     * including the accepted aliases {@code openlineage.enabled}, the dotted form, and a nested
     * {@code openlineage} map. Process environment and cluster configuration cannot turn reporting
     * on for a job that did not opt in. After that job-level check, the remaining options still
     * resolve with the shared {@link LineageConfig} precedence. Invalid non-enabled options
     * therefore do not affect a disabled job, while a job-level auth token is still rejected.
     */
    public static LineageConfig resolveConfig(
            Map<String, ?> jobOptions, Map<String, ?> clusterOptions, Map<String, ?> environment) {
        LineageConfig.rejectJobAuthToken(jobOptions);
        if (!isLineageEnabled(jobOptions, clusterOptions, environment)) {
            return LineageConfig.defaults();
        }
        return LineageConfig.resolve(jobOptions, clusterOptions, environment);
    }

    /**
     * Returns whether this Flink job explicitly enabled lineage in its own {@code env} block.
     *
     * <p>The cluster and process-environment arguments are ignored for enablement so that {@code
     * OPENLINEAGE_ENABLED=true} cannot start reporting for a job that never set {@code
     * openlineage_enabled}. Alias lookup still goes through {@link LineageConfig#isEnabled} with
     * empty environment and cluster maps, which keeps the job-key rules in one place. A malformed
     * job flag still fails the call.
     */
    public static boolean isLineageEnabled(
            Map<String, ?> jobOptions, Map<String, ?> clusterOptions, Map<String, ?> environment) {
        return LineageConfig.isEnabled(
                jobOptions, Collections.<String, Object>emptyMap(), Collections.emptyMap());
    }

    /**
     * Logs that lineage was requested on a starter that cannot report it.
     *
     * <p>Only the enabled flag is read. Illegal timeout, retry, URL or transport values are not
     * resolved, and a failure while reading the flag is logged rather than thrown, so a Flink 1.13
     * or 1.15 job is not failed by lineage settings that starter will never use. A job-level auth
     * token is rejected by the caller before this method runs.
     *
     * @param jobOptions the job {@code env} block
     */
    public static void warnIfEnabledButUnsupported(Map<String, ?> jobOptions) {
        try {
            if (isLineageEnabled(
                    jobOptions, Collections.<String, Object>emptyMap(), Collections.emptyMap())) {
                LOGGER.warn(
                        "Lineage reporting is enabled but this Flink starter does not support it;"
                                + " the status hook API requires Flink 1.16 or later, so use the"
                                + " flink-20-starter. No lineage events will be reported for this"
                                + " job.");
            }
        } catch (VirtualMachineError error) {
            throw error;
        } catch (Throwable error) {
            LOGGER.warn(
                    "Lineage reporting is not supported by this Flink starter, and its enabled"
                            + " flag could not be read: {}",
                    error.toString());
        }
    }

    /**
     * Registers the 1.20-only status hook and the attached-mode terminal listener.
     *
     * @return the stream graph the caller must submit, or null when lineage was not registered and
     *     the caller must fall back to its own submission path
     */
    public static StreamGraph register(
            StreamExecutionEnvironment environment,
            LineageConfig config,
            JobContext jobContext,
            List<LineageDataset> inputs,
            List<LineageDataset> outputs,
            String jobName) {
        return register(
                environment,
                config,
                jobContext,
                inputs,
                outputs,
                jobName,
                outputs != null && outputs.size() == 1);
    }

    /**
     * Registers lineage and records whether job-wide sink counters may be attached to the single
     * output.
     *
     * <p>{@code statisticsAttributable} must be decided from the sink configs, not from {@code
     * outputs.size()}. A Console sink or a failed extractor can leave one extracted dataset while
     * another writer still contributes to {@code SinkWriteCount} and {@code SinkWriteBytes}.
     */
    public static StreamGraph register(
            StreamExecutionEnvironment environment,
            LineageConfig config,
            JobContext jobContext,
            List<LineageDataset> inputs,
            List<LineageDataset> outputs,
            String jobName,
            boolean statisticsAttributable) {
        try {
            if (config == null || !config.enabled()) {
                return null;
            }
            if (outputs == null || outputs.isEmpty()) {
                // Reporting is enabled, so producing nothing is a result the operator needs to
                // see; otherwise a job whose sinks resolved to no dataset looks identical to a
                // working one that simply has no lineage yet.
                LOGGER.info(
                        "No lineage events built for job {}: none of its sinks resolved to a"
                                + " supported dataset",
                        jobName);
                return null;
            }
            if (!FlinkLineageHooks.isSupported()) {
                LOGGER.warn(
                        "Lineage reporting is enabled but the running Flink version does not"
                                + " expose the job status hook API, which requires Flink 1.16 or"
                                + " later. No lineage events will be reported for job {}.",
                        jobName);
                return null;
            }
            List<LineageEvent> events = createEvents(config, jobContext, inputs, outputs, jobName);
            try {
                // One delivery cycle for the whole set. The call stays on the submit thread, and
                // the wait is bounded by that cycle: a failed send skips the remaining outputs.
                LineageRuntime.emitEach(config, events, null);
            } catch (Throwable error) {
                LOGGER.warn("Failed to emit Flink lineage start event", error);
            }

            // Explicitly non-clearing: the no-argument overload clears the environment's
            // transformations, so any later failure here would leave the caller's fallback
            // execute(jobName) with an empty topology instead of a job that simply has no lineage.
            StreamGraph streamGraph = environment.getStreamGraph(false);
            streamGraph.setJobName(jobName);
            if (!FlinkLineageHooks.register(
                    streamGraph,
                    environment,
                    config.withAuthToken(null),
                    events,
                    statisticsAttributable && outputs.size() == 1)) {
                return null;
            }
            // Stated before submission because the JobManager-side failure that follows a missing
            // deployment is a bare ClassNotFoundException that never mentions lineage.
            LOGGER.info(
                    "Registered the lineage job status hook; the JobManager must be able to load {}"
                            + " from {} in $FLINK_HOME/lib, otherwise job submission fails",
                    HOOK_HANDLER_CLASS,
                    HOOK_ARTIFACT);
            return streamGraph;
        } catch (Throwable error) {
            LOGGER.warn("Failed to register Flink lineage support: {}", error.toString(), error);
            return null;
        }
    }

    /**
     * Closes runs that were started for a submission Flink rejected before {@code onJobSubmitted}.
     *
     * <p>Flink notifies {@code JobListener} only when submission completes as a failed future. A
     * synchronous executor rejection, such as the local executor refusing {@code
     * execution.attached=false}, throws before that callback, so the client is the only remaining
     * place that can emit the terminal event. The call is best effort and never replaces the
     * original submission failure.
     */
    public static void closeUnsubmittedRuns() {
        try {
            FlinkLineageHooks.closeUnsubmittedRuns();
        } catch (Throwable error) {
            LOGGER.warn("Failed to close unsubmitted Flink lineage runs", error);
        }
    }

    /**
     * Drops the submission state registered on this thread.
     *
     * <p>Called after {@link #closeUnsubmittedRuns()} so a reused submission thread does not retain
     * the previous run's configuration and start events. The client listener keeps its own
     * reference to that state, so removing the thread-local does not affect a callback that is
     * already in flight or that Flink invokes later.
     */
    public static void clearCurrentSubmission() {
        try {
            FlinkLineageHooks.clearCurrentSubmission();
        } catch (Throwable error) {
            LOGGER.warn("Failed to clear the current Flink lineage submission", error);
        }
    }

    /**
     * Explains a job submission that failed because the status hook is missing on the JobManager.
     *
     * <p>The hook is a structural field of the JobGraph, not user code, so the JobManager
     * deserializes it with the system class loader before any user class loader exists. Shipping
     * the class in the submitted job jar is therefore not enough, and Flink reports only a bare
     * {@code ClassNotFoundException} from {@code JobSubmitHandler.loadJobGraph}, which does not say
     * that lineage caused it or how to fix it.
     *
     * <p>Failing the submission is intended: a job that silently loses its lineage is worse than
     * one that refuses to start. This only makes the reason actionable.
     *
     * <p>The failure is recognised from the message rather than from the exception type, because
     * the deployment this exists for is a session cluster submitted over REST: there the
     * JobManager-side failure never crosses the wire as an exception object. The client sees a
     * {@code RestClientException} whose message carries the server-side stack trace as text, so a
     * type check alone would never match. The message must report the hook class as the one that
     * could not be loaded, so neither an unrelated failure that mentions the class nor an unrelated
     * missing class in the same trace is misreported as a missing deployment.
     *
     * @param failure the exception thrown by job submission
     * @return an explanatory message, or {@code null} when the failure is unrelated to lineage
     */
    public static String describeMissingHookClass(Throwable failure) {
        for (Throwable current = failure;
                current != null && current != current.getCause();
                current = current.getCause()) {
            String message = current.getMessage();
            if (message == null || !message.contains(HOOK_HANDLER_CLASS)) {
                continue;
            }
            if (!reportsUnloadableHookClass(current, message)) {
                continue;
            }
            return "Execute Flink job error: lineage reporting is enabled, but the JobManager"
                    + " cannot load "
                    + HOOK_HANDLER_CLASS
                    + ". The job status hook is part of the JobGraph and is deserialized by the"
                    + " JobManager before the user class loader exists, so shipping it in the"
                    + " submitted jar is not enough. Install "
                    + HOOK_ARTIFACT
                    + " in $FLINK_HOME/lib on the JobManager and restart it, or set"
                    + " openlineage_enabled=false to submit without lineage.";
        }
        return null;
    }

    /**
     * Returns whether a link in the cause chain reports that the hook class could not be loaded,
     * either as the exception type or, for a failure relayed as text across the REST boundary, in
     * its message.
     *
     * <p>A relayed message carries a whole server-side stack trace, which can name several failures
     * at once. The class-loading failure and the hook class must therefore appear as one {@code
     * Throwable.toString()} pair rather than merely somewhere in the same text; otherwise a
     * submission that failed over an unrelated missing class would be reported as a missing lineage
     * deployment, and the caller replaces the top-level message with that explanation.
     */
    private static boolean reportsUnloadableHookClass(Throwable current, String message) {
        if (current instanceof ClassNotFoundException || current instanceof NoClassDefFoundError) {
            return true;
        }
        String binaryName = HOOK_HANDLER_CLASS;
        // NoClassDefFoundError names the class in internal form.
        String internalName = HOOK_HANDLER_CLASS.replace('.', '/');
        return message.contains(ClassNotFoundException.class.getName() + ": " + binaryName)
                || message.contains(NoClassDefFoundError.class.getName() + ": " + binaryName)
                || message.contains(NoClassDefFoundError.class.getName() + ": " + internalName);
    }

    /** Returns whether a completed result came from an attached client execution. */
    public static boolean isAttachedJobExecutionResult(
            JobExecutionResult result, Throwable executionError) {
        try {
            return executionError == null && result != null && result.isJobExecutionResult();
        } catch (Throwable error) {
            LOGGER.warn("Unable to determine whether Flink execution was attached", error);
            return false;
        }
    }

    /**
     * Reads job-wide sink counters from an attached execution result.
     *
     * <p>The counters are returned only when every contributing write can be attributed to one
     * output dataset, because {@code SinkWriteCount} and {@code SinkWriteBytes} are job totals.
     * Copying those totals onto a table while another sink also wrote would report the wrong row
     * and byte counts. A missing counter stays {@code null} so the event can still carry the other
     * value.
     *
     * @param result the attached Flink execution result
     * @param statisticsAttributable whether every sink write belongs to the single output dataset
     * @return statistics for the single output, or {@code null} when they cannot be attributed
     */
    public static LineageOutputStatistics singleOutputStatistics(
            JobExecutionResult result, boolean statisticsAttributable) {
        if (!statisticsAttributable || result == null) {
            return null;
        }
        try {
            if (!result.isJobExecutionResult()) {
                return null;
            }
            Map<String, Object> accumulators = result.getAllAccumulatorResults();
            Long rowCount = readAccumulator(accumulators, MetricNames.SINK_WRITE_COUNT);
            Long size = readAccumulator(accumulators, MetricNames.SINK_WRITE_BYTES);
            if (rowCount == null && size == null) {
                return null;
            }
            return new LineageOutputStatistics(rowCount, size, "attempted");
        } catch (Throwable error) {
            LOGGER.warn("Unable to read Flink sink counters for lineage output statistics", error);
            return null;
        }
    }

    /**
     * Reads sink counters using an extracted-dataset count.
     *
     * <p>A count of one is treated as attributable. Callers that know a Console sink or a failed
     * extractor also wrote must pass {@code false} through {@link
     * #singleOutputStatistics(JobExecutionResult, boolean)}.
     */
    public static LineageOutputStatistics singleOutputStatistics(
            JobExecutionResult result, int outputCount) {
        return singleOutputStatistics(result, outputCount == 1);
    }

    /**
     * Reads one sink accumulator. Exact names win; otherwise values whose keys contain the metric
     * name are summed, skipping rate metrics such as {@code SinkWriteBytesPerSeconds}.
     */
    private static Long readAccumulator(Map<String, Object> accumulators, String metricName) {
        if (accumulators == null || accumulators.isEmpty()) {
            return null;
        }
        if (accumulators.containsKey(metricName)) {
            return asLong(accumulators.get(metricName));
        }
        Long total = null;
        for (Map.Entry<String, Object> entry : accumulators.entrySet()) {
            String key = entry.getKey();
            if (key == null
                    || !key.contains(metricName)
                    || key.contains("PerSeconds")
                    || key.contains("QPS")) {
                continue;
            }
            Long value = asLong(entry.getValue());
            if (value == null) {
                continue;
            }
            total = total == null ? value : total + value;
        }
        return total;
    }

    private static Long asLong(Object value) {
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        if (value == null) {
            return null;
        }
        try {
            return Long.parseLong(value.toString());
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private static List<LineageEvent> createEvents(
            LineageConfig config,
            JobContext jobContext,
            List<LineageDataset> inputs,
            List<LineageDataset> outputs,
            String jobName) {
        List<LineageEvent> events = new ArrayList<>();
        for (LineageDataset output : outputs) {
            Map<String, Object> properties = new LinkedHashMap<>(config.runProperties());
            properties.put("engine", "flink");
            events.add(
                    LineageEvent.builder()
                            .runId(
                                    LineageRunIds.forJob(
                                            jobContext.getJobId(),
                                            output.namespace(),
                                            output.name(),
                                            null))
                            .eventTime(ZonedDateTime.now(ZoneOffset.UTC))
                            .eventType(LineageEventType.START)
                            .jobNamespace(config.namespace())
                            .jobName(jobName)
                            .producer(config.producer())
                            .runFacet(config.runFacet())
                            .runProperties(properties)
                            .inputs(inputs)
                            .outputs(Collections.singletonList(output))
                            .build());
        }
        return events;
    }
}
