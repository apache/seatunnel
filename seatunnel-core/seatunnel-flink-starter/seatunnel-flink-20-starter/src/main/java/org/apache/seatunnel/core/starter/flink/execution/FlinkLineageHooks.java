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

import org.apache.seatunnel.lineage.LineageConfig;
import org.apache.seatunnel.lineage.LineageEvent;
import org.apache.seatunnel.lineage.LineageEventType;
import org.apache.seatunnel.lineage.LineageRuntime;
import org.apache.seatunnel.lineage.flink.FlinkClusterOptions;
import org.apache.seatunnel.lineage.flink.LineageJobStatusHook;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.JobListener;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The Flink 1.20 lineage registration, overriding the unsupported one in the common starter.
 *
 * <p>This class exists per Flink version rather than in the common starter because {@code
 * JobStatusHook} is a 1.16+ API: a module compiled against 1.15 can neither name the interface nor
 * call {@code StreamGraph.registerJobStatusHook}. Only this half is version-specific — event
 * construction, configuration resolution and the deployment diagnostics stay in {@link
 * FlinkLineageSupport}.
 */
final class FlinkLineageHooks {
    private static final Logger LOGGER = LoggerFactory.getLogger(FlinkLineageHooks.class);

    /**
     * Submission state for the lineage registration on this thread. {@code FlinkExecution} submits
     * on the same thread that registered the listener, so the catch path can close a run whose
     * {@code onJobSubmitted} callback never ran.
     */
    private static final ThreadLocal<SubmissionState> CURRENT = new ThreadLocal<>();

    private FlinkLineageHooks() {}

    /** Returns whether this starter can register a job status hook. */
    static boolean isSupported() {
        return true;
    }

    /**
     * Registers the JobManager-side status hook and the client-side terminal listener.
     *
     * @param streamGraph the graph the hook is attached to
     * @param environment the environment the result listener is registered on
     * @param config lineage configuration with the auth token already removed
     * @param events the start events whose runs the hook closes
     * @return whether the hook was registered
     */
    static boolean register(
            StreamGraph streamGraph,
            StreamExecutionEnvironment environment,
            LineageConfig config,
            List<LineageEvent> events) {
        SubmissionState state = new SubmissionState(config, events);
        CURRENT.set(state);
        try {
            streamGraph.registerJobStatusHook(new LineageJobStatusHook(config, events));
        } catch (Throwable error) {
            // START events are already on the wire (FlinkLineageSupport.register emits them before
            // calling here). Without a correcting terminal event the receiver keeps those runs
            // open until its abandoned-run timeout, so close them as ABORT and refuse registration.
            LOGGER.warn("Failed to register Flink lineage job status hook", error);
            state.emitAbort();
            return false;
        }
        try {
            environment.registerJobListener(new TerminalEventListener(state));
        } catch (Throwable error) {
            LOGGER.warn("Failed to register Flink lineage result listener", error);
            state.emitAbort();
            return false;
        }
        return true;
    }

    /**
     * Emits {@code FAIL} for a registered submission that Flink rejected before acceptance.
     *
     * <p>Does nothing when the listener already closed the runs, or when the JobManager accepted
     * the job and the status hook now owns the terminal event.
     */
    static void closeUnsubmittedRuns() {
        SubmissionState state = CURRENT.get();
        if (state != null) {
            state.closeIfUnsubmitted();
        }
    }

    /**
     * Drops the submission state for this thread.
     *
     * <p>{@link TerminalEventListener} keeps its own {@link SubmissionState} reference, so removing
     * the thread-local does not change a callback Flink invokes after submission returns.
     */
    static void clearCurrentSubmission() {
        CURRENT.remove();
    }

    /**
     * Reports the terminal events only the submitting client can report.
     *
     * <p>The JobManager hook owns {@code COMPLETE}, including for an attached submission whose
     * client dies before {@code onJobExecuted}. This listener closes runs when submission fails
     * before a hook can run on the JobManager.
     */
    private static final class TerminalEventListener implements JobListener {
        /** Owned by the listener, not by {@link #CURRENT}. Clearing the thread-local is safe. */
        private final SubmissionState state;

        private TerminalEventListener(SubmissionState state) {
            this.state = state;
        }

        /**
         * Closes the runs whose start events were already sent when the submission fails.
         *
         * <p>The start events describe the job the caller is about to run and are sent before the
         * graph reaches the cluster, so a submission that never starts would otherwise leave every
         * one of those runs open on the receiver until its abandoned-run timeout. That is not a
         * corner case here: a JobManager without {@code seatunnel-lineage-flink} in its {@code
         * lib/} directory fails the submission by design, and this integration is what makes it
         * fail.
         *
         * <p>Flink calls this with a null client and the failure on that path, which is the first
         * point at which the client knows the job will not run. A submission whose reply was lost
         * after the JobManager accepted the job reports FAIL here and is later corrected by the
         * hook's own terminal event, which the receiver sees last.
         */
        @Override
        public void onJobSubmitted(JobClient jobClient, Throwable throwable) {
            if (throwable == null) {
                // The JobManager accepted the job. From here the status hook owns COMPLETE, FAIL
                // and ABORT, including for a detached client that returns immediately.
                state.markAccepted();
                return;
            }
            try {
                state.emitFailIfUnsent();
            } catch (Throwable error) {
                LOGGER.warn("Failed to close the Flink lineage runs of a failed submission", error);
            }
        }

        @Override
        public void onJobExecuted(JobExecutionResult result, Throwable executionError) {
            // COMPLETE is sent by LineageJobStatusHook.onFinished. Emitting it here as well would
            // depend on this client staying connected until the job finishes, which is exactly the
            // attached-submission failure mode: a killed client or a dropped REST connection would
            // leave the run with START and no terminal event. The hook event carries no output
            // statistics, so nothing is lost by not sending a client copy.
        }
    }

    /**
     * Shared client-side view of one lineage registration.
     *
     * <p>{@code accepted} is set when Flink reports a successful submission. {@code terminalSent}
     * is set before the client emits {@code FAIL} or {@code ABORT}, so a later catch-path close
     * cannot send a second terminal event for the same runs.
     */
    private static final class SubmissionState {
        private final LineageConfig config;
        private final List<LineageEvent> events;
        private final AtomicBoolean accepted = new AtomicBoolean();
        private final AtomicBoolean terminalSent = new AtomicBoolean();

        private SubmissionState(LineageConfig config, List<LineageEvent> events) {
            this.config = config;
            this.events = events;
        }

        private void markAccepted() {
            accepted.set(true);
        }

        private void closeIfUnsubmitted() {
            if (accepted.get()) {
                return;
            }
            emitFailIfUnsent();
        }

        private void emitFailIfUnsent() {
            if (accepted.get() || !terminalSent.compareAndSet(false, true)) {
                return;
            }
            try {
                emit(LineageEventType.FAIL);
            } catch (Throwable error) {
                LOGGER.warn("Failed to close the Flink lineage runs of a failed submission", error);
            }
        }

        /**
         * Closes runs whose START events were already emitted when hook registration fails.
         *
         * <p>Uses ABORT rather than FAIL: the job never reached the JobManager, so there is no
         * failed execution to report — only an abandoned attempt to attach lineage to a submission
         * that will fall back to a plain {@code execute(jobName)}.
         */
        private void emitAbort() {
            if (!terminalSent.compareAndSet(false, true)) {
                return;
            }
            try {
                emit(LineageEventType.ABORT);
            } catch (Throwable error) {
                LOGGER.warn(
                        "Failed to abort Flink lineage runs after hook registration failed", error);
            }
        }

        /** Sends one terminal event for every run this registration owns. */
        private void emit(LineageEventType eventType) {
            LineageConfig runtimeConfig =
                    LineageConfig.resolve(
                            config.toNonSensitiveMap(),
                            FlinkClusterOptions.load(),
                            System.getenv());
            List<LineageEvent> prepared = new ArrayList<>(events.size());
            for (LineageEvent event : events) {
                prepared.add(
                        event.withEventType(eventType)
                                .withRunProperty(LineageJobStatusHook.FLINK_JOB_ID_PROPERTY, null));
            }
            LineageRuntime.emitEach(runtimeConfig, prepared, null);
        }
    }
}
