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

package org.apache.seatunnel.engine.e2e.checkpointnotify;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Test-only sink used by {@code CancelRacesCheckpointNotifyFailureIT}. It has no side effects; its
 * only job is to let the test hold the {@code CheckpointFinishedOperation} of one real checkpoint
 * on the worker and then fail it on command.
 *
 * <p>The aggregated committer is what makes this work: Zeta reports a completed checkpoint back to
 * the tasks through {@code CheckpointFinishedOperation}, and that operation ends up calling the
 * sink's commit. While the test gate is armed, the first commit call parks inside the worker
 * operation, so the master stays inside {@code CheckpointCoordinator#notifyCompleted}, holding the
 * coordinator monitor while the RPC is still in flight. Releasing the gate with the failure flag
 * makes that operation throw, which is the "notify checkpoint completed failed" path.
 *
 * <p>Only the FIRST commit call is gated; later calls run through untouched, so a 2-generic-thread
 * CI machine cannot starve the concurrently requested cancellation behind parked operations.
 *
 * <p>The Zeta cluster of the engine E2E tests runs inside the test JVM, so the static state lets
 * the test coordinate the gate without relying on wall-clock timing.
 */
public class GateCheckpointNotifySink implements SeaTunnelSink<SeaTunnelRow, Void, String, String> {

    /**
     * Commit calls that entered the gate. One per checkpoint completion report, so the test can
     * wait for a real checkpoint to be in the completion-notification phase.
     */
    public static final AtomicLong ENTERED_COMMITS = new AtomicLong();

    /** Commit calls that finished normally, for debugging. */
    public static final AtomicLong COMPLETED_COMMITS = new AtomicLong();

    private static final AtomicReference<CountDownLatch> COMMIT_GATE = new AtomicReference<>();

    private static final AtomicBoolean THROW_AFTER_GATE = new AtomicBoolean(false);

    public static void reset() {
        ENTERED_COMMITS.set(0);
        COMPLETED_COMMITS.set(0);
        THROW_AFTER_GATE.set(false);
        COMMIT_GATE.set(null);
    }

    public static void armGate(CountDownLatch gate) {
        THROW_AFTER_GATE.set(false);
        COMMIT_GATE.set(gate);
    }

    public static void releaseGateWithFailure() {
        CountDownLatch gate = COMMIT_GATE.getAndSet(null);
        THROW_AFTER_GATE.set(true);
        if (gate != null) {
            gate.countDown();
        }
    }

    @Override
    public String getPluginName() {
        return GateCheckpointNotifySinkFactory.IDENTIFIER;
    }

    @Override
    public SinkWriter<SeaTunnelRow, String, Void> createWriter(SinkWriter.Context context) {
        return new GatedWriter();
    }

    @Override
    public Optional<Serializer<String>> getCommitInfoSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    @Override
    public Optional<SinkAggregatedCommitter<String, String>> createAggregatedCommitter() {
        return Optional.of(new GatedAggregatedCommitter());
    }

    @Override
    public Optional<Serializer<String>> getAggregatedCommitInfoSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    /** Writer that drops every row and always hands a commit info to the aggregated committer. */
    private static class GatedWriter implements SinkWriter<SeaTunnelRow, String, Void> {

        @Override
        public void write(SeaTunnelRow element) {}

        @Override
        public Optional<String> prepareCommit() {
            return Optional.of("gate");
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {}
    }

    /**
     * Aggregated committer whose first commit call parks on the test gate and, when the gate is
     * released with the failure flag set, throws so the checkpoint-completed notification fails.
     */
    private static class GatedAggregatedCommitter
            implements SinkAggregatedCommitter<String, String> {

        private final AtomicBoolean gated = new AtomicBoolean(false);

        @Override
        public List<String> commit(List<String> aggregatedCommitInfo) {
            ENTERED_COMMITS.incrementAndGet();
            if (gated.compareAndSet(false, true)) {
                CountDownLatch gate = COMMIT_GATE.get();
                if (gate != null) {
                    try {
                        gate.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(
                                "Interrupted while waiting on the commit gate", e);
                    }
                }
                if (THROW_AFTER_GATE.get()) {
                    // Mimic a transactional sink whose commit publication fails: the checkpoint
                    // notification RPC carrying this commit fails with it.
                    throw new RuntimeException(
                            "injected commit failure after the gate was released");
                }
            }
            COMPLETED_COMMITS.incrementAndGet();
            return Collections.emptyList();
        }

        @Override
        public List<String> restoreCommit(List<String> aggregatedCommitInfo) {
            // The task-startup restore re-commit must not consume the notify gate: the gate is
            // reserved for a real checkpoint completion notification.
            return Collections.emptyList();
        }

        @Override
        public String combine(List<String> commitInfos) {
            return String.join(",", commitInfos);
        }

        @Override
        public void abort(List<String> aggregatedCommitInfo) {}

        @Override
        public void close() {}
    }
}
