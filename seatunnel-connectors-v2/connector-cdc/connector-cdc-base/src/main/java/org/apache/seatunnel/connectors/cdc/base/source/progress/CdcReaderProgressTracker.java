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

package org.apache.seatunnel.connectors.cdc.base.source.progress;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.source.MetricValue;
import org.apache.seatunnel.api.source.SourcePosition;
import org.apache.seatunnel.api.source.SourceReaderMetrics;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SourceSplitStateBase;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/** Maintains the latest immutable report without performing I/O from the record-emission path. */
public final class CdcReaderProgressTracker {

    private static final long PUBLICATION_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);
    private final String connectorType;
    private final String positionType;
    private final SourceReaderMetrics initialReport;
    private final AtomicReference<ReaderState> latestState = new AtomicReference<>();
    private final LongSupplier nanoClock;

    // Confined to the reader thread. Offsets are mutable, so retain only the immutable strings
    // of the last successful emission, never an Offset or a reference to its live map.
    private Map<String, String> pendingCoordinates = new HashMap<>();
    private Map<String, String> scratch = new HashMap<>();
    private ReaderState pendingSample;
    private long pendingChangeAt;
    private Long pendingEventAt;

    @VisibleForTesting
    public static long publicationIntervalNanos() {
        return PUBLICATION_INTERVAL_NANOS;
    }

    public CdcReaderProgressTracker(String connectorType, String positionType) {
        this(connectorType, positionType, System::nanoTime);
    }

    @VisibleForTesting
    public CdcReaderProgressTracker(
            String connectorType, String positionType, LongSupplier nanoClock) {
        this.connectorType = connectorType;
        this.positionType = Objects.requireNonNull(positionType, "positionType must not be null");
        this.nanoClock = nanoClock;
        this.initialReport =
                new SourceReaderMetrics(
                        "UNKNOWN",
                        null,
                        MetricValue.unavailable(),
                        0L,
                        null,
                        java.util.Collections.singletonMap("connector", connectorType));
    }

    /** Records a configured/restored start, not evidence that this reader consumed a record. */
    public void recordSplitState(SourceSplitStateBase splitState) {
        recordState(splitState, null, false, 0L);
    }

    /**
     * A metadata record can end catch-up without advancing the consumed position. Change only the
     * lifecycle so the detached sample, its accuracy and its timestamps stay together.
     */
    public void recordCatchUpCompleted(SourceSplitStateBase splitState) {
        publishPending();
        String splitId = splitState.splitId();
        latestState.updateAndGet(
                previous ->
                        previous != null
                                        && Objects.equals(previous.splitId, splitId)
                                        && "CATCH_UP".equals(previous.lifecycle)
                                ? new ReaderState(
                                        splitId,
                                        "INCREMENTAL",
                                        previous.position,
                                        previous.lastPositionChangeAt,
                                        previous.latestSourceEventAt,
                                        previous.emissionObserved,
                                        previous.superseded,
                                        previous.publishedAtNanos)
                                : previous);
    }

    /**
     * Tests the publication budget without reading offset coordinates. Call only after successful
     * processing; first consumption and split/lifecycle changes bypass the sampling interval.
     */
    public boolean shouldRecordEmission(SourceSplitStateBase splitState) {
        ReaderState previous = latestState.get();
        if (previous == null
                || !previous.emissionObserved
                || !Objects.equals(previous.splitId, splitState.splitId())
                || !previous.lifecycle.equals(lifecycle(splitState))
                || nanoClock.getAsLong() - previous.publishedAtNanos
                        >= PUBLICATION_INTERVAL_NANOS) {
            return true;
        }
        // A later successful observation supersedes the sample even if no further record arrives.
        if (!previous.superseded) {
            latestState.compareAndSet(previous, previous.supersededSample());
        }
        return false;
    }

    /** Publishes a selected successful observation as one detached position/lifecycle tuple. */
    public void recordEmission(
            SourceSplitStateBase splitState, Long sourceEventTime, long observedAt) {
        publishPending();
        recordState(splitState, sourceEventTime, true, observedAt);
    }

    public void observeEmission(SourceSplitStateBase split, Long eventAt, long observedAt) {
        if (shouldRecordEmission(split)) {
            recordEmission(split, eventAt, observedAt);
            return;
        }
        ReaderState sample = latestState.get();
        Offset offset =
                split.isSnapshotSplitState()
                        ? null
                        : split.asIncrementalSplitState().getStartupOffset();
        Map<String, String> values = offset == null ? null : offset.getOffset();
        if (values != null && values.size() > 32) {
            return;
        }
        // Stage a candidate before replacing the last good position. A bad native key or a
        // throwing offset must not erase an emission that is still waiting to be published.
        if (values == null || !scratch.keySet().equals(values.keySet())) {
            scratch.clear();
        }
        if (values != null) {
            for (Map.Entry<String, String> entry : values.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    scratch.put(entry.getKey(), entry.getValue());
                } else {
                    scratch.remove(entry.getKey());
                }
            }
        }
        if (sample != pendingSample) {
            pendingChangeAt = sample.lastPositionChangeAt;
            pendingCoordinates.clear();
            if (sample.position != null) {
                pendingCoordinates.putAll(sample.position.getCoordinates());
            }
        }
        if (!pendingCoordinates.equals(scratch)) {
            if (!scratch.isEmpty() && !pendingCoordinates.keySet().equals(scratch.keySet())) {
                // Only a new key set needs validation. Reuse the API's bounds and naming rules.
                SourcePosition validated = new SourcePosition(positionType, 1, scratch);
                scratch.clear();
                scratch.putAll(validated.getCoordinates());
            }
            Map<String, String> previous = pendingCoordinates;
            pendingCoordinates = scratch;
            scratch = previous;
            if (!pendingCoordinates.isEmpty()) {
                pendingChangeAt = observedAt;
            }
        }
        pendingEventAt = eventAt != null && eventAt > 0 ? eventAt : null;
        pendingSample = sample;
    }

    /** Called by the reader on empty polls too, so a final event cannot remain unsampled. */
    public void publishIfDue() {
        if (pendingSample != null
                && nanoClock.getAsLong() - pendingSample.publishedAtNanos
                        >= PUBLICATION_INTERVAL_NANOS) {
            publishPending();
        }
    }

    private void publishPending() {
        ReaderState sample = pendingSample;
        pendingSample = null;
        if (sample == null || sample != latestState.get()) {
            return;
        }
        SourcePosition position =
                pendingCoordinates.isEmpty()
                        ? null
                        : new SourcePosition(positionType, 1, pendingCoordinates);
        pendingCoordinates.clear();
        scratch.clear();
        latestState.compareAndSet(
                sample,
                new ReaderState(
                        sample.splitId,
                        sample.lifecycle,
                        position,
                        pendingChangeAt,
                        pendingEventAt,
                        true,
                        false,
                        nanoClock.getAsLong()));
    }

    /**
     * Marks the reader as finished: it has processed every split it will receive and signalled that
     * no more elements follow. The last published split and position are retained so a consumer can
     * still see where a bounded job stopped.
     */
    public void recordCompleted() {
        publishPending();
        latestState.updateAndGet(
                previous ->
                        new ReaderState(
                                previous == null ? null : previous.splitId,
                                "COMPLETED",
                                previous == null ? null : previous.position,
                                previous == null ? 0L : previous.lastPositionChangeAt,
                                previous == null ? null : previous.latestSourceEventAt,
                                previous != null && previous.emissionObserved,
                                previous != null && previous.superseded,
                                nanoClock.getAsLong()));
    }

    /** Samples one immutable state; an unconsumed starting position is only best effort. */
    public SourceReaderMetrics current() {
        ReaderState state = latestState.get();
        if (state == null) {
            return initialReport;
        }
        SourcePosition position = state.position;
        MetricValue<SourcePosition> consumedPosition =
                position == null
                        ? MetricValue.unavailable()
                        : state.emissionObserved && !state.superseded
                                ? MetricValue.exact(position)
                                : MetricValue.bestEffort(position);
        return new SourceReaderMetrics(
                state.lifecycle,
                state.splitId,
                consumedPosition,
                state.lastPositionChangeAt,
                state.latestSourceEventAt,
                java.util.Collections.singletonMap("connector", connectorType));
    }

    private void recordState(
            SourceSplitStateBase splitState,
            Long sourceEventTime,
            boolean emissionObserved,
            long observedAt) {
        String splitId = splitState.splitId();
        if (splitId == null
                || splitId.isBlank()
                || splitId.length() > 1024
                || splitId.chars().anyMatch(Character::isISOControl)) {
            return;
        }
        String lifecycle = lifecycle(splitState);
        Offset offset = null;
        if (!splitState.isSnapshotSplitState()) {
            IncrementalSplitState incrementalState = splitState.asIncrementalSplitState();
            offset = incrementalState.getStartupOffset();
        }
        // Offsets can be mutated in place before processing succeeds. Detach coordinates at
        // publication so polling never observes that live state or advances failed emissions.
        SourcePosition position = CdcProgressPositions.fromOffset(positionType, offset);
        long publishedAtNanos = nanoClock.getAsLong();
        latestState.updateAndGet(
                previous ->
                        nextState(
                                previous,
                                splitId,
                                lifecycle,
                                position,
                                sourceEventTime,
                                emissionObserved,
                                observedAt,
                                publishedAtNanos));
    }

    private static String lifecycle(SourceSplitStateBase splitState) {
        if (splitState.isSnapshotSplitState()) {
            return "SNAPSHOT";
        }
        return splitState.asIncrementalSplitState().isEnterPureIncrementPhase()
                ? "INCREMENTAL"
                : "CATCH_UP";
    }

    private ReaderState nextState(
            ReaderState previous,
            String splitId,
            String lifecycle,
            SourcePosition position,
            Long sourceEventTime,
            boolean emissionObserved,
            long observedAt,
            long publishedAtNanos) {
        // An assignment alone cannot replace the last emitted position with another split's start.
        if (!emissionObserved
                && previous != null
                && previous.emissionObserved
                && previous.position != null
                && !Objects.equals(previous.splitId, splitId)) {
            return previous;
        }
        if (!emissionObserved || (previous != null && !Objects.equals(previous.splitId, splitId))) {
            previous = null;
        }
        boolean emittedPositionChanged =
                emissionObserved
                        && position != null
                        && (previous == null
                                || !previous.emissionObserved
                                || previous.position == null
                                || !previous.position
                                        .getCoordinates()
                                        .equals(position.getCoordinates()));
        long lastPositionChangeAt =
                emittedPositionChanged
                        ? observedAt
                        : previous == null ? 0L : previous.lastPositionChangeAt;
        Long latestSourceEventAt =
                sourceEventTime != null && sourceEventTime > 0 ? sourceEventTime : null;
        return new ReaderState(
                splitId,
                lifecycle,
                position,
                lastPositionChangeAt,
                latestSourceEventAt,
                emissionObserved || (previous != null && previous.emissionObserved),
                false,
                publishedAtNanos);
    }

    private static final class ReaderState {
        private final String splitId;
        private final String lifecycle;
        private final SourcePosition position;
        private final long lastPositionChangeAt;
        private final Long latestSourceEventAt;
        private final boolean emissionObserved;
        private final boolean superseded;
        private final long publishedAtNanos;

        private ReaderState(
                String splitId,
                String lifecycle,
                SourcePosition position,
                long lastPositionChangeAt,
                Long latestSourceEventAt,
                boolean emissionObserved,
                boolean superseded,
                long publishedAtNanos) {
            this.splitId = splitId;
            this.lifecycle = lifecycle;
            this.position = position;
            this.lastPositionChangeAt = lastPositionChangeAt;
            this.latestSourceEventAt = latestSourceEventAt;
            this.emissionObserved = emissionObserved;
            this.superseded = superseded;
            this.publishedAtNanos = publishedAtNanos;
        }

        private ReaderState supersededSample() {
            return new ReaderState(
                    splitId,
                    lifecycle,
                    position,
                    lastPositionChangeAt,
                    latestSourceEventAt,
                    emissionObserved,
                    true,
                    publishedAtNanos);
        }
    }
}
