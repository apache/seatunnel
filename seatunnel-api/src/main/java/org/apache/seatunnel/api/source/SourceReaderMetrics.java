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
package org.apache.seatunnel.api.source;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Map;
import java.util.Objects;

/**
 * An immutable snapshot of the progress that one {@link SourceReader} owns.
 *
 * <p>A reader reports what it has observed itself: the phase it is in, the last record it emitted
 * and when. It does not report split planning or assignment, which {@link SourceEnumeratorMetrics}
 * covers, and it does not report checkpointed positions; checkpoint state stays the only recovery
 * position. An engine that collects a snapshot adds task identity, attempt and observation time.
 *
 * <p><b>Phase</b>
 *
 * <ul>
 *   <li>{@link #PHASE_UNKNOWN}: the reader holds no split yet.
 *   <li>{@link #PHASE_READING}: the reader holds a split and is reading. Finishing one split while
 *       another one waits is still reading.
 *   <li>{@link #PHASE_COMPLETED}: the reader was told that no more splits follow and has drained
 *       every split it holds.
 * </ul>
 *
 * <p>A source may report a finer phase in place of {@link #PHASE_READING}; a CDC source reports
 * {@code SNAPSHOT}, {@code CATCH_UP} and {@code INCREMENTAL}. A consumer treats a phase it does not
 * know as {@link #PHASE_READING}.
 *
 * <p><b>Position</b>
 *
 * <p>The position is the position of the last record this reader emitted, and the active split id
 * is the split that record came from. The two always describe the same record: when the reader
 * moves on to another split, both keep describing the last emitted record until the first record of
 * the new split is emitted. A record that is consumed but not emitted, such as a heartbeat or a
 * filtered event, does not advance the position.
 *
 * <p>A reader that has not emitted any record yet may report the start position of the split it
 * holds as {@link MetricAccuracy#BEST_EFFORT}, or no position at all. While no position is
 * reported, the active split id is the split the reader is working on, or {@code null} when it has
 * none.
 *
 * <p><b>Timestamps</b>
 *
 * <p>{@code lastPositionChangeAt} moves only when the position moves. Publishing the same position
 * again, when the source is idle or the reader completes, keeps the earlier time, so an idle source
 * shows an unchanged position with an old timestamp. {@code lastSourceEventAt} is the source's own
 * event time of the last emitted record, and {@code null} when that record has none; the time of an
 * earlier record is not carried over.
 *
 * <p><b>Details</b>
 *
 * <p>Details are connector-specific and opaque to the engine: at most 32 entries, with keys and
 * values of at most 256 characters. A split id has at most 1024 UTF-16 code units and contains no
 * control characters. A connector with longer native identifiers can use a stable opaque id. Like
 * coordinates, details and the active split id must not contain credentials.
 */
@Experimental
public final class SourceReaderMetrics {

    /** The reader holds no split yet. */
    public static final String PHASE_UNKNOWN = "UNKNOWN";

    /** The reader holds a split and is reading. */
    public static final String PHASE_READING = "READING";

    /** No more splits follow and the reader has drained every split it holds. */
    public static final String PHASE_COMPLETED = "COMPLETED";

    private final String phase;
    private final String activeSplitId;
    private final MetricValue<SourcePosition> position;
    private final long lastPositionChangeAt;
    private final Long lastSourceEventAt;
    private final Map<String, String> details;

    /**
     * Creates a snapshot.
     *
     * @param phase one of the phase constants or a source-specific phase; 1 to 64 characters
     * @param activeSplitId the split that produced {@code position}; required when a position is
     *     present, otherwise the split being read or {@code null}; never blank
     * @param position the position of the last emitted record, or a value without payload
     * @param lastPositionChangeAt epoch milliseconds of the last position change, {@code 0} if the
     *     position has not changed yet; never negative
     * @param lastSourceEventAt source event time of the last emitted record in epoch milliseconds,
     *     or {@code null} when that record has none
     * @param details connector-specific details; copied
     * @throws NullPointerException if {@code phase}, {@code position} or {@code details} is null
     * @throws IllegalArgumentException if a value breaks one of the rules above
     */
    public SourceReaderMetrics(
            String phase,
            String activeSplitId,
            MetricValue<SourcePosition> position,
            long lastPositionChangeAt,
            Long lastSourceEventAt,
            Map<String, String> details) {
        this.phase = SourceMetricsChecks.name("phase", phase, SourceMetricsChecks.MAX_PHASE_LENGTH);
        this.position = Objects.requireNonNull(position, "position must not be null");
        if (position.isPresent() && activeSplitId == null) {
            throw new IllegalArgumentException(
                    "activeSplitId must name the split that produced the position");
        }
        this.activeSplitId =
                activeSplitId == null
                        ? null
                        : SourceMetricsChecks.name(
                                "activeSplitId",
                                activeSplitId,
                                SourceMetricsChecks.MAX_SPLIT_ID_LENGTH);
        if (lastPositionChangeAt < 0) {
            throw new IllegalArgumentException("lastPositionChangeAt must not be negative");
        }
        this.lastPositionChangeAt = lastPositionChangeAt;
        this.lastSourceEventAt = lastSourceEventAt;
        this.details = SourceMetricsChecks.details(details);
    }

    public String getPhase() {
        return phase;
    }

    /**
     * Returns the split that produced {@link #getPosition()} when a position is present, otherwise
     * the split being read, or {@code null} when the reader has none.
     */
    public String getActiveSplitId() {
        return activeSplitId;
    }

    /** Returns the position of the last emitted record; never {@code null}. */
    public MetricValue<SourcePosition> getPosition() {
        return position;
    }

    /** Returns when the position last changed in epoch milliseconds, or {@code 0}. */
    public long getLastPositionChangeAt() {
        return lastPositionChangeAt;
    }

    /**
     * Returns the source event time of the last emitted record in epoch milliseconds, or {@code
     * null} when that record has none.
     */
    public Long getLastSourceEventAt() {
        return lastSourceEventAt;
    }

    /** Returns the unmodifiable connector-specific details. */
    public Map<String, String> getDetails() {
        return details;
    }
}
