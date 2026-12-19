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

package org.apache.seatunnel.connectors.cdc.base.source.split.state;

import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;

import io.debezium.relational.TableId;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** The state of split to describe the change log of table(s). */
@Getter
@Setter
public class IncrementalSplitState extends SourceSplitStateBase {

    private List<TableId> tableIds;

    /** Minimum watermark for SnapshotSplits for all tables in this IncrementalSplit */
    private Offset startupOffset;

    // A connector can update and reassign the same mutable offset object.
    @Setter(AccessLevel.NONE)
    private long positionRevision;

    public void setStartupOffset(Offset startupOffset) {
        this.startupOffset = startupOffset;
        positionRevision++;
    }

    /** Obtained by configuration, may not end */
    private Offset stopOffset;

    private Offset maxSnapshotSplitsHighWatermark;
    private volatile boolean enterPureIncrementPhase;

    /** Restored per-table offsets, see {@link IncrementalSplit#getTableStartupOffsets()}. */
    private Map<TableId, Offset> tableStartupOffsets;

    public IncrementalSplitState(IncrementalSplit split) {
        super(split);
        this.tableIds = split.getTableIds();
        this.startupOffset = split.getStartupOffset();
        this.stopOffset = split.getStopOffset();
        this.tableStartupOffsets = split.getTableStartupOffsets();

        if (split.getCompletedSnapshotSplitInfos().isEmpty()) {
            this.maxSnapshotSplitsHighWatermark = null;
            this.enterPureIncrementPhase = true;
        } else {
            this.maxSnapshotSplitsHighWatermark =
                    split.getCompletedSnapshotSplitInfos().stream()
                            .filter(e -> e.getWatermark() != null)
                            .max(Comparator.comparing(o -> o.getWatermark().getHighWatermark()))
                            .map(e -> e.getWatermark().getHighWatermark())
                            .get();
            this.enterPureIncrementPhase = false;
        }
    }

    @Override
    public IncrementalSplit toSourceSplit() {
        final IncrementalSplit incrementalSplit = split.asIncrementalSplit();
        return new IncrementalSplit(
                incrementalSplit.splitId(),
                getTableIds(),
                getStartupOffset(),
                getStopOffset(),
                incrementalSplit.getCompletedSnapshotSplitInfos(),
                new ArrayList<>(),
                new HashMap<>(),
                pendingTableStartupOffsets());
    }

    /**
     * A restored table offset only needs to be checkpointed until the split has read past it, so
     * entries at or before the current startup offset are dropped.
     */
    private Map<TableId, Offset> pendingTableStartupOffsets() {
        Map<TableId, Offset> pending = new HashMap<>();
        if (tableStartupOffsets == null) {
            return pending;
        }
        tableStartupOffsets.forEach(
                (tableId, offset) -> {
                    if (startupOffset == null || offset.isAfter(startupOffset)) {
                        pending.put(tableId, offset);
                    }
                });
        return pending;
    }

    public synchronized boolean markEnterPureIncrementPhaseIfNeed(Offset currentRecordPosition) {
        if (enterPureIncrementPhase) {
            return false;
        }

        if (currentRecordPosition.isAtOrAfter(maxSnapshotSplitsHighWatermark)) {
            split.asIncrementalSplit().getCompletedSnapshotSplitInfos().clear();
            this.enterPureIncrementPhase = true;
            return true;
        }

        return false;
    }

    public synchronized boolean autoEnterPureIncrementPhaseIfAllowed() {
        if (!enterPureIncrementPhase
                && maxSnapshotSplitsHighWatermark.compareTo(startupOffset) == 0) {
            split.asIncrementalSplit().getCompletedSnapshotSplitInfos().clear();
            enterPureIncrementPhase = true;
            return true;
        }
        return false;
    }
}
