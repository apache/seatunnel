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

import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;

import io.debezium.relational.TableId;
import lombok.Getter;
import lombok.Setter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** The state of split to describe the change log of table(s). */
@Getter
@Setter
public class IncrementalSplitState extends SourceSplitStateBase {

    private List<TableId> tableIds;

    /** Minimum watermark for SnapshotSplits for all tables in this IncrementalSplit */
    private Offset startupOffset;

    /**
     * Transaction identifier paired with {@link #startupOffset} when set from an emitted record.
     */
    private String startupOffsetTxId;

    /** Obtained by configuration, may not end */
    private Offset stopOffset;

    private Offset maxSnapshotSplitsHighWatermark;
    private volatile boolean enterPureIncrementPhase;

    /** Restored per-table offsets, see {@link IncrementalSplit#getTableStartupOffsets()}. */
    private Map<TableId, Offset> tableStartupOffsets;

    /**
     * Latest successfully emitted record offsets per table for record-boundary-capable dialects.
     */
    private final Map<TableId, Offset> emittedRecordOffsets = new HashMap<>();

    /**
     * Dialect transaction identifiers (e.g. MySQL {@code source.gtid}, or empty string when
     * non-GTID) paired with {@link #emittedRecordOffsets}.
     */
    private final Map<TableId, String> emittedRecordTxIds = new HashMap<>();

    /**
     * Remaining millisecond startup timestamps for tables that have not yet emitted a qualifying
     * record in this split.
     */
    private final Map<TableId, Long> pendingTableStartupTimestamps = new HashMap<>();

    public IncrementalSplitState(IncrementalSplit split) {
        this(split, null);
    }

    public IncrementalSplitState(IncrementalSplit split, StartupConfig startupConfig) {
        super(split);
        this.tableIds = split.getTableIds();
        this.startupOffset = split.getStartupOffset();
        this.stopOffset = split.getStopOffset();
        this.tableStartupOffsets = new HashMap<>(split.getTableStartupOffsets());

        for (Map.Entry<TableId, String> entry :
                split.getEmittedBoundaryTransactionIds().entrySet()) {
            TableId tableId = entry.getKey();
            Offset boundary = this.tableStartupOffsets.getOrDefault(tableId, this.startupOffset);
            if (boundary != null && boundary.supportsRecordBoundary()) {
                String txId = normalizeTxId(entry.getValue());
                this.emittedRecordOffsets.put(tableId, boundary);
                this.emittedRecordTxIds.put(tableId, txId);
                if (this.startupOffset != null
                        && this.startupOffset.equals(boundary)
                        && this.startupOffsetTxId == null) {
                    this.startupOffsetTxId = txId;
                }
            }
        }
        this.pendingTableStartupTimestamps.putAll(split.getPendingTableStartupTimestamps());
        if (this.pendingTableStartupTimestamps.isEmpty()
                && startupConfig != null
                && startupConfig.getStartupMode() == StartupMode.TIMESTAMP
                && startupConfig.getTimestamp() != null
                && startupConfig.getTimestamp() >= 0L
                && this.startupOffset != null
                && this.startupOffset.isTimestampOffset()
                && !this.tableStartupOffsets.isEmpty()
                && this.tableIds != null) {
            for (TableId tableId : this.tableIds) {
                if (!this.tableStartupOffsets.containsKey(tableId)) {
                    this.pendingTableStartupTimestamps.put(tableId, startupConfig.getTimestamp());
                }
            }
        }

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

    public void setStartupOffset(Offset startupOffset) {
        this.startupOffset = startupOffset;
        this.startupOffsetTxId = null;
    }

    public boolean hasPendingTableStartupTimestamps() {
        return !pendingTableStartupTimestamps.isEmpty();
    }

    public void recordEmittedData(TableId tableId, Offset position, Long messageTimestamp) {
        recordEmittedData(tableId, position, null, messageTimestamp);
    }

    public void recordEmittedData(
            TableId tableId, Offset position, String transactionId, Long messageTimestamp) {
        this.startupOffset = position;
        String normalizedTxId = normalizeTxId(transactionId);
        this.startupOffsetTxId = normalizedTxId;
        if (tableId != null && position != null && position.supportsRecordBoundary()) {
            this.emittedRecordOffsets.put(tableId, position);
            this.emittedRecordTxIds.put(tableId, normalizedTxId);
            if (this.tableStartupOffsets != null) {
                this.tableStartupOffsets.remove(tableId);
            }
        }
        if (tableId != null) {
            Long pendingTs = this.pendingTableStartupTimestamps.get(tableId);
            if (pendingTs != null
                    && (pendingTs == 0L
                            || (messageTimestamp != null
                                    && (messageTimestamp == 0L
                                            || messageTimestamp >= pendingTs)))) {
                this.pendingTableStartupTimestamps.remove(tableId);
            }
        }
    }

    @Override
    public IncrementalSplit toSourceSplit() {
        final IncrementalSplit incrementalSplit = split.asIncrementalSplit();
        Map<TableId, Offset> pendingOffsets = new HashMap<>();
        Map<TableId, String> checkpointEmittedTxIds = new HashMap<>();
        collectCheckpointTableBoundaries(pendingOffsets, checkpointEmittedTxIds);
        Map<TableId, Long> checkpointPendingTimestamps = new HashMap<>();
        if (!pendingTableStartupTimestamps.isEmpty()) {
            Set<TableId> activeTables =
                    tableIds == null ? Collections.emptySet() : new HashSet<>(tableIds);
            pendingTableStartupTimestamps.forEach(
                    (tableId, ts) -> {
                        if (tableIds == null || activeTables.contains(tableId)) {
                            checkpointPendingTimestamps.put(tableId, ts);
                        }
                    });
        }
        return new IncrementalSplit(
                incrementalSplit.splitId(),
                getTableIds(),
                getStartupOffset(),
                getStopOffset(),
                incrementalSplit.getCompletedSnapshotSplitInfos(),
                new ArrayList<>(),
                new HashMap<>(),
                pendingOffsets,
                checkpointEmittedTxIds,
                checkpointPendingTimestamps);
    }

    /**
     * Drops a restored table offset from {@code tableStartupOffsets} only once the split's current
     * startup offset is provably past it. When an emitted boundary matches the current startup
     * offset, its entry in {@code tableStartupOffsets} is omitted while its emitted marker and
     * transaction ID are preserved; when ordering cannot be proven, the boundary is retained
     * conservatively.
     */
    private void collectCheckpointTableBoundaries(
            Map<TableId, Offset> pendingOffsets, Map<TableId, String> checkpointEmittedTxIds) {
        Set<TableId> trackedTables = new LinkedHashSet<>();
        if (tableIds != null) {
            trackedTables.addAll(tableIds);
        }
        if (tableStartupOffsets != null) {
            trackedTables.addAll(tableStartupOffsets.keySet());
        }
        trackedTables.addAll(emittedRecordOffsets.keySet());

        for (TableId tableId : trackedTables) {
            Offset configuredBoundary =
                    tableStartupOffsets == null ? null : tableStartupOffsets.get(tableId);
            Offset emittedBoundary = emittedRecordOffsets.get(tableId);
            String emittedTxId = emittedRecordTxIds.get(tableId);

            Offset effectiveBoundary = configuredBoundary;
            boolean effectiveEmitted = false;
            String effectiveTxId = "";
            if (emittedBoundary != null) {
                if (effectiveBoundary == null
                        || emittedBoundary.equals(effectiveBoundary)
                        || !emittedBoundary.isBefore(effectiveBoundary)) {
                    effectiveBoundary = emittedBoundary;
                    effectiveEmitted = true;
                    effectiveTxId = normalizeTxId(emittedTxId);
                }
            }
            if (effectiveBoundary == null) {
                continue;
            }
            if (startupOffset == null) {
                pendingOffsets.put(tableId, effectiveBoundary);
                if (effectiveEmitted) {
                    checkpointEmittedTxIds.put(tableId, effectiveTxId);
                }
                continue;
            }
            if (effectiveEmitted) {
                if (isSameEmittedBoundary(
                        startupOffset, startupOffsetTxId, effectiveBoundary, effectiveTxId)) {
                    checkpointEmittedTxIds.put(tableId, effectiveTxId);
                    continue;
                }
                Optional<Boolean> startupAtOrBeforeBoundary =
                        startupOffset.isAtOrBeforeEmittedRecord(
                                startupOffsetTxId, effectiveBoundary, effectiveTxId);
                if (startupAtOrBeforeBoundary.isPresent() && !startupAtOrBeforeBoundary.get()) {
                    if (startupOffset.supportsRecordBoundary() && startupOffsetTxId != null) {
                        checkpointEmittedTxIds.put(tableId, normalizeTxId(startupOffsetTxId));
                    }
                    continue;
                }
                pendingOffsets.put(tableId, effectiveBoundary);
                checkpointEmittedTxIds.put(tableId, effectiveTxId);
            } else if (!effectiveBoundary.equals(startupOffset)
                    && effectiveBoundary.isAfter(startupOffset)) {
                pendingOffsets.put(tableId, effectiveBoundary);
            }
        }
    }

    private static boolean isSameEmittedBoundary(
            Offset startupOffset, String startupOffsetTxId, Offset boundary, String boundaryTxId) {
        if (!startupOffset.equals(boundary)) {
            return false;
        }
        if (boundaryTxId == null || boundaryTxId.isEmpty()) {
            return startupOffsetTxId == null || startupOffsetTxId.isEmpty();
        }
        return boundaryTxId.equalsIgnoreCase(startupOffsetTxId);
    }

    private static String normalizeTxId(String transactionId) {
        return transactionId == null ? "" : transactionId;
    }

    public synchronized boolean markEnterPureIncrementPhaseIfNeed(Offset currentRecordPosition) {
        return markEnterPureIncrementPhaseIfNeed(currentRecordPosition, null);
    }

    public synchronized boolean markEnterPureIncrementPhaseIfNeed(
            Offset currentRecordPosition, String currentRecordTxId) {
        if (enterPureIncrementPhase) {
            return false;
        }

        Optional<Boolean> afterWatermark =
                currentRecordPosition.isAfterWatermark(
                        currentRecordTxId, maxSnapshotSplitsHighWatermark);
        boolean reached =
                afterWatermark.isPresent()
                        ? afterWatermark.get()
                        : currentRecordPosition.isAtOrAfter(maxSnapshotSplitsHighWatermark);
        if (reached) {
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
