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

/**
 * An immutable snapshot of the progress that one {@link SourceSplitEnumerator} owns.
 *
 * <p>An enumerator reports split planning and assignment as far as it knows them itself. It never
 * infers what readers are doing; {@link SourceReaderMetrics} covers that.
 *
 * <p><b>Counts</b>
 *
 * <p>Every split is counted once, by its split id:
 *
 * <ul>
 *   <li>{@code unsplitUnitCount}: discovered units, such as tables, files or partitions, that have
 *       not been turned into splits yet.
 *   <li>{@code pendingSplitCount}: splits that wait for a reader.
 *   <li>{@code assignedSplitCount}: splits currently assigned to a reader, completed or not.
 *   <li>{@code completedSplitCount}: assigned splits the enumerator was told are complete. An
 *       enumerator that is never told reports {@link MetricAccuracy#UNSUPPORTED}, not zero.
 *   <li>{@code inFlightSplitCount}: assigned splits the enumerator has not been told are complete.
 * </ul>
 *
 * <p>A split that comes back through {@link SourceSplitEnumerator#addSplitsBack} leaves the
 * assigned and in-flight counts and is pending again, so assigning it a second time does not count
 * it twice. This also holds for an enumerator that discards the returned split and creates it again
 * for the next reader.
 *
 * <p>The counts describe the splits the enumerator tracks now; they are not totals for the job.
 * When an enumerator stops tracking a group of splits, as a CDC enumerator does with its snapshot
 * splits once the snapshot phase is finished, those splits leave every count.
 *
 * <p>Present counts are never negative. Among {@link MetricAccuracy#EXACT} counts, in-flight and
 * completed never exceed assigned, and when all three are exact, assigned equals in-flight plus
 * completed. An enumerator that reports completion as {@link MetricAccuracy#UNSUPPORTED} is never
 * told that a split is complete, so its exact in-flight count equals its exact assigned count.
 * Counts are exact only when they were read together under the lock that guards the split state;
 * counts read without it are {@link MetricAccuracy#BEST_EFFORT}, which these rules do not
 * constrain.
 *
 * <p><b>Phase</b>
 *
 * <ul>
 *   <li>{@link #PHASE_DISCOVERING}: units are still being discovered or turned into splits.
 *   <li>{@link #PHASE_ASSIGNING}: splits wait for a reader.
 *   <li>{@link #PHASE_COMPLETED}: discovery and assignment are done. This says nothing about
 *       readers; the in-flight count shows how many assigned splits are not known to be complete.
 *       An enumerator goes back to {@link #PHASE_ASSIGNING} when a split is returned to it.
 * </ul>
 *
 * <p>A consumer must not treat a phase it does not know as {@link #PHASE_COMPLETED}.
 *
 * <p><b>Details</b>
 *
 * <p>Details are connector-specific and opaque to the engine: at most 32 entries, with keys and
 * values of at most 256 characters. They must not contain credentials.
 */
@Experimental
public final class SourceEnumeratorMetrics {

    /** Units are still being discovered or turned into splits. */
    public static final String PHASE_DISCOVERING = "DISCOVERING";

    /** Splits wait for a reader. */
    public static final String PHASE_ASSIGNING = "ASSIGNING";

    /** Discovery and assignment are done. */
    public static final String PHASE_COMPLETED = "COMPLETED";

    private final String phase;
    private final MetricValue<Integer> pendingSplitCount;
    private final MetricValue<Integer> assignedSplitCount;
    private final MetricValue<Integer> inFlightSplitCount;
    private final MetricValue<Integer> completedSplitCount;
    private final MetricValue<Integer> unsplitUnitCount;
    private final Map<String, String> details;

    /**
     * Creates a snapshot.
     *
     * @param phase one of the phase constants or a source-specific phase; 1 to 64 characters
     * @param pendingSplitCount splits that exist and wait for a reader
     * @param assignedSplitCount splits currently assigned to a reader
     * @param inFlightSplitCount assigned splits not known to be complete
     * @param completedSplitCount assigned splits known to be complete
     * @param unsplitUnitCount discovered units not turned into splits yet
     * @param details connector-specific details; copied
     * @throws NullPointerException if an argument is null
     * @throws IllegalArgumentException if a count is negative, exact counts contradict each other,
     *     or the phase or details break their limits
     */
    public SourceEnumeratorMetrics(
            String phase,
            MetricValue<Integer> pendingSplitCount,
            MetricValue<Integer> assignedSplitCount,
            MetricValue<Integer> inFlightSplitCount,
            MetricValue<Integer> completedSplitCount,
            MetricValue<Integer> unsplitUnitCount,
            Map<String, String> details) {
        this.phase = SourceMetricsChecks.name("phase", phase, SourceMetricsChecks.MAX_PHASE_LENGTH);
        this.pendingSplitCount = SourceMetricsChecks.count("pendingSplitCount", pendingSplitCount);
        this.assignedSplitCount =
                SourceMetricsChecks.count("assignedSplitCount", assignedSplitCount);
        this.inFlightSplitCount =
                SourceMetricsChecks.count("inFlightSplitCount", inFlightSplitCount);
        this.completedSplitCount =
                SourceMetricsChecks.count("completedSplitCount", completedSplitCount);
        this.unsplitUnitCount = SourceMetricsChecks.count("unsplitUnitCount", unsplitUnitCount);
        checkExactSplitCounts(assignedSplitCount, inFlightSplitCount, completedSplitCount);
        this.details = SourceMetricsChecks.details(details);
    }

    public String getPhase() {
        return phase;
    }

    public MetricValue<Integer> getPendingSplitCount() {
        return pendingSplitCount;
    }

    public MetricValue<Integer> getAssignedSplitCount() {
        return assignedSplitCount;
    }

    public MetricValue<Integer> getInFlightSplitCount() {
        return inFlightSplitCount;
    }

    public MetricValue<Integer> getCompletedSplitCount() {
        return completedSplitCount;
    }

    public MetricValue<Integer> getUnsplitUnitCount() {
        return unsplitUnitCount;
    }

    /** Returns the unmodifiable connector-specific details. */
    public Map<String, String> getDetails() {
        return details;
    }

    private static void checkExactSplitCounts(
            MetricValue<Integer> assigned,
            MetricValue<Integer> inFlight,
            MetricValue<Integer> completed) {
        if (!isExact(assigned)) {
            return;
        }
        long assignedCount = assigned.getValue();
        if (isExact(inFlight) && inFlight.getValue() > assignedCount) {
            throw new IllegalArgumentException(
                    "inFlightSplitCount must not exceed assignedSplitCount");
        }
        if (isExact(completed) && completed.getValue() > assignedCount) {
            throw new IllegalArgumentException(
                    "completedSplitCount must not exceed assignedSplitCount");
        }
        if (isExact(inFlight)
                && isExact(completed)
                && assignedCount != (long) inFlight.getValue() + completed.getValue()) {
            throw new IllegalArgumentException(
                    "assignedSplitCount must equal inFlightSplitCount plus completedSplitCount");
        }
        if (isExact(inFlight)
                && completed.getAccuracy() == MetricAccuracy.UNSUPPORTED
                && assignedCount != inFlight.getValue()) {
            throw new IllegalArgumentException(
                    "inFlightSplitCount must equal assignedSplitCount"
                            + " when completedSplitCount is unsupported");
        }
    }

    private static boolean isExact(MetricValue<Integer> count) {
        return count.getAccuracy() == MetricAccuracy.EXACT;
    }
}
