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

package org.apache.seatunnel.api.cdc;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Objects;

/**
 * Immutable split-assignment facts owned by one CDC source enumerator.
 *
 * <p>Assigned count includes running and completed assigned splits. Prepared remaining count covers
 * splits that have already been created but not assigned. Remaining unchunked table count covers
 * tables that have not been converted into snapshot splits yet. These categories are intentionally
 * separate so lazy chunk creation is not hidden behind one ambiguous remaining count.
 *
 * <p>Per-split details are not part of this report; counts describe the complete state.
 */
@Experimental
public final class CdcEnumeratorProgressReport {

    /** Connector identifier returned by the source plugin. */
    private final String connectorType;

    /** Snapshot assignment state owned by the enumerator. */
    private final CdcSnapshotAssignmentStatus snapshotAssignmentStatus;

    /** Total number of splits assigned during the current snapshot lifecycle. */
    private final CdcProgressValue<Integer> assignedSplitCount;

    /** Number of assigned splits with a completed watermark. */
    private final CdcProgressValue<Integer> completedSplitCount;

    /** Number of assigned splits without a completed watermark. */
    private final CdcProgressValue<Integer> runningSplitCount;

    /** Number of already-created splits waiting for assignment. */
    private final CdcProgressValue<Integer> preparedRemainingSplitCount;

    /** Number of captured tables that have not been chunked into splits. */
    private final CdcProgressValue<Integer> remainingUnchunkedTableCount;

    /**
     * Creates a report.
     *
     * <p>Present count values must be non-negative. Assigned must equal completed plus running only
     * when all three counts are {@link CdcProgressAccuracy#EXACT}; mixed-accuracy counts need not
     * satisfy that equality.
     */
    public CdcEnumeratorProgressReport(
            String connectorType,
            CdcSnapshotAssignmentStatus snapshotAssignmentStatus,
            CdcProgressValue<Integer> assignedSplitCount,
            CdcProgressValue<Integer> completedSplitCount,
            CdcProgressValue<Integer> runningSplitCount,
            CdcProgressValue<Integer> preparedRemainingSplitCount,
            CdcProgressValue<Integer> remainingUnchunkedTableCount) {
        this.connectorType =
                Objects.requireNonNull(connectorType, "connectorType must not be null");
        this.snapshotAssignmentStatus =
                Objects.requireNonNull(
                        snapshotAssignmentStatus, "snapshotAssignmentStatus must not be null");
        this.assignedSplitCount =
                Objects.requireNonNull(assignedSplitCount, "assignedSplitCount must not be null");
        this.completedSplitCount =
                Objects.requireNonNull(completedSplitCount, "completedSplitCount must not be null");
        this.runningSplitCount =
                Objects.requireNonNull(runningSplitCount, "runningSplitCount must not be null");
        this.preparedRemainingSplitCount =
                Objects.requireNonNull(
                        preparedRemainingSplitCount,
                        "preparedRemainingSplitCount must not be null");
        this.remainingUnchunkedTableCount =
                Objects.requireNonNull(
                        remainingUnchunkedTableCount,
                        "remainingUnchunkedTableCount must not be null");
        validateCount("assignedSplitCount", assignedSplitCount);
        validateCount("completedSplitCount", completedSplitCount);
        validateCount("runningSplitCount", runningSplitCount);
        validateCount("preparedRemainingSplitCount", preparedRemainingSplitCount);
        validateCount("remainingUnchunkedTableCount", remainingUnchunkedTableCount);
        validateExactSplitCounts(assignedSplitCount, completedSplitCount, runningSplitCount);
    }

    public String getConnectorType() {
        return connectorType;
    }

    public CdcSnapshotAssignmentStatus getSnapshotAssignmentStatus() {
        return snapshotAssignmentStatus;
    }

    public CdcProgressValue<Integer> getAssignedSplitCount() {
        return assignedSplitCount;
    }

    public CdcProgressValue<Integer> getCompletedSplitCount() {
        return completedSplitCount;
    }

    public CdcProgressValue<Integer> getRunningSplitCount() {
        return runningSplitCount;
    }

    public CdcProgressValue<Integer> getPreparedRemainingSplitCount() {
        return preparedRemainingSplitCount;
    }

    public CdcProgressValue<Integer> getRemainingUnchunkedTableCount() {
        return remainingUnchunkedTableCount;
    }

    private static void validateCount(String name, CdcProgressValue<Integer> count) {
        if (count.getValue() != null && count.getValue() < 0) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
    }

    private static void validateExactSplitCounts(
            CdcProgressValue<Integer> assigned,
            CdcProgressValue<Integer> completed,
            CdcProgressValue<Integer> running) {
        if (assigned.getAccuracy() == CdcProgressAccuracy.EXACT
                && completed.getAccuracy() == CdcProgressAccuracy.EXACT
                && running.getAccuracy() == CdcProgressAccuracy.EXACT
                && assigned.getValue().longValue()
                        != completed.getValue().longValue() + running.getValue().longValue()) {
            throw new IllegalArgumentException(
                    "assignedSplitCount must equal completedSplitCount plus runningSplitCount");
        }
    }
}
