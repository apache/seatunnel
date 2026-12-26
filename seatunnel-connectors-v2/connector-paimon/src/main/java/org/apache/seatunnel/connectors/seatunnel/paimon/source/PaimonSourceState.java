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

package org.apache.seatunnel.connectors.seatunnel.paimon.source;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.Map;

/** Checkpoint of pending Paimon splits and the enumerator's scan progress. */
public class PaimonSourceState implements Serializable {

    private static final long serialVersionUID = 1L;

    private final Deque<PaimonSourceSplit> assignedSplits;

    private final @Nullable Long currentSnapshotId;

    private final Map<String, Long> currentSnapshotIds;

    /** A completed batch plan can have no pending splits. Older checkpoints default to false. */
    private final boolean batchSnapshotPlanned;

    public PaimonSourceState(
            Deque<PaimonSourceSplit> assignedSplits, @Nullable Long currentSnapshotId) {
        this(assignedSplits, currentSnapshotId, false);
    }

    public PaimonSourceState(
            Deque<PaimonSourceSplit> assignedSplits, boolean batchSnapshotPlanned) {
        this(assignedSplits, null, batchSnapshotPlanned);
    }

    private PaimonSourceState(
            Deque<PaimonSourceSplit> assignedSplits,
            @Nullable Long currentSnapshotId,
            boolean batchSnapshotPlanned) {
        this.assignedSplits = new LinkedList<>(assignedSplits);
        this.currentSnapshotId = currentSnapshotId;
        this.currentSnapshotIds = Collections.emptyMap();
        this.batchSnapshotPlanned = batchSnapshotPlanned;
    }

    public PaimonSourceState(
            Deque<PaimonSourceSplit> assignedSplits, Map<String, Long> currentSnapshotIds) {
        this.assignedSplits = new LinkedList<>(assignedSplits);
        this.currentSnapshotIds = new HashMap<>(currentSnapshotIds);
        this.currentSnapshotId = getSingleSnapshotId(this.currentSnapshotIds);
        this.batchSnapshotPlanned = false;
    }

    public Deque<PaimonSourceSplit> getAssignedSplits() {
        return assignedSplits;
    }

    public boolean isBatchSnapshotPlanned() {
        return batchSnapshotPlanned;
    }

    public @Nullable Long getCurrentSnapshotId() {
        return currentSnapshotId;
    }

    public Map<String, Long> getCurrentSnapshotIds() {
        return currentSnapshotIds == null ? Collections.emptyMap() : currentSnapshotIds;
    }

    private static @Nullable Long getSingleSnapshotId(Map<String, Long> currentSnapshotIds) {
        if (currentSnapshotIds.size() != 1) {
            return null;
        }
        return currentSnapshotIds.values().iterator().next();
    }
}
