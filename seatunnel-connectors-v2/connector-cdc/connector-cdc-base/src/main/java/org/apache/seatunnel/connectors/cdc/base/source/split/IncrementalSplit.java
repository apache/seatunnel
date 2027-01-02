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

package org.apache.seatunnel.connectors.cdc.base.source.split;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;

import io.debezium.relational.TableId;
import lombok.Getter;
import lombok.ToString;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

@ToString
@Getter
public class IncrementalSplit extends SourceSplitBase {
    private static final long serialVersionUID = 1L;

    /** All the tables that this incremental split needs to capture. */
    private final List<TableId> tableIds;

    /** Minimum watermark for SnapshotSplits for all tables in this IncrementalSplit */
    private final Offset startupOffset;

    /** Obtained by configuration, may not end */
    private final Offset stopOffset;

    /**
     * SnapshotSplit information for all tables in this IncrementalSplit. <br>
     * Used to support Exactly-Once.
     */
    private final List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos;

    // Remove in the next version
    @Deprecated private SeaTunnelDataType checkpointDataType;
    private List<CatalogTable> checkpointTables;

    // debezium history table changes
    private final Map<TableId, byte[]> historyTableChanges;

    /**
     * Offsets that tables restored from a checkpoint had already been read up to, kept only for
     * tables whose offset is after {@link #startupOffset}. This happens when tables restored from
     * different incremental splits are regrouped into one split, which then starts at the earliest
     * of their offsets. Used to support Exactly-Once.
     *
     * <p>Null for splits restored from checkpoints written before this field existed.
     */
    private final Map<TableId, Offset> tableStartupOffsets;

    /**
     * Tables whose effective recovery boundary ({@code tableStartupOffsets.get(table)} or {@link
     * #startupOffset}) comes from an already emitted change record on a dialect that supports
     * exclusive record positioning, mapped to the dialect transaction identifier of that record
     * (e.g. MySQL {@code source.gtid}, or empty string when non-GTID).
     *
     * <p>Null for splits restored from checkpoints written before this field existed.
     */
    private final Map<TableId, String> emittedBoundaryTransactionIds;

    /**
     * Configured millisecond startup timestamps for tables that still require timestamp-based
     * startup filtering when grouped into a split alongside tables restored from concrete offsets.
     *
     * <p>Null for splits restored from checkpoints written before this field existed.
     */
    private final Map<TableId, Long> pendingTableStartupTimestamps;

    public IncrementalSplit(
            String splitId,
            List<TableId> capturedTables,
            Offset startupOffset,
            Offset stopOffset,
            List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos) {
        this(
                splitId,
                capturedTables,
                startupOffset,
                stopOffset,
                completedSnapshotSplitInfos,
                new ArrayList<>(),
                new HashMap<>());
    }

    @Deprecated
    public IncrementalSplit(IncrementalSplit split, SeaTunnelDataType checkpointDataType) {
        this(
                split.splitId(),
                split.getTableIds(),
                split.getStartupOffset(),
                split.getStopOffset(),
                split.getCompletedSnapshotSplitInfos(),
                checkpointDataType);
    }

    public IncrementalSplit(
            IncrementalSplit split,
            List<CatalogTable> tables,
            Map<TableId, byte[]> historyTableChanges) {
        this(
                split.splitId(),
                split.getTableIds(),
                split.getStartupOffset(),
                split.getStopOffset(),
                split.getCompletedSnapshotSplitInfos(),
                tables,
                historyTableChanges,
                split.getTableStartupOffsets(),
                split.getEmittedBoundaryTransactionIds(),
                split.getPendingTableStartupTimestamps());
    }

    @Deprecated
    public IncrementalSplit(
            String splitId,
            List<TableId> capturedTables,
            Offset startupOffset,
            Offset stopOffset,
            List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos,
            SeaTunnelDataType checkpointDataType) {
        super(splitId);
        this.tableIds = capturedTables;
        this.startupOffset = startupOffset;
        this.stopOffset = stopOffset;
        this.completedSnapshotSplitInfos = completedSnapshotSplitInfos;
        this.checkpointDataType = checkpointDataType;
        this.historyTableChanges = new HashMap<>();
        this.tableStartupOffsets = new HashMap<>();
        this.emittedBoundaryTransactionIds = new HashMap<>();
        this.pendingTableStartupTimestamps = new HashMap<>();
    }

    public IncrementalSplit(
            String splitId,
            List<TableId> capturedTables,
            Offset startupOffset,
            Offset stopOffset,
            List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos,
            List<CatalogTable> checkpointTables,
            Map<TableId, byte[]> historyTableChanges) {
        this(
                splitId,
                capturedTables,
                startupOffset,
                stopOffset,
                completedSnapshotSplitInfos,
                checkpointTables,
                historyTableChanges,
                new HashMap<>(),
                new HashMap<>(),
                new HashMap<>());
    }

    public IncrementalSplit(
            String splitId,
            List<TableId> capturedTables,
            Offset startupOffset,
            Offset stopOffset,
            List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos,
            List<CatalogTable> checkpointTables,
            Map<TableId, byte[]> historyTableChanges,
            Map<TableId, Offset> tableStartupOffsets) {
        this(
                splitId,
                capturedTables,
                startupOffset,
                stopOffset,
                completedSnapshotSplitInfos,
                checkpointTables,
                historyTableChanges,
                tableStartupOffsets,
                new HashMap<>(),
                new HashMap<>());
    }

    public IncrementalSplit(
            String splitId,
            List<TableId> capturedTables,
            Offset startupOffset,
            Offset stopOffset,
            List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos,
            List<CatalogTable> checkpointTables,
            Map<TableId, byte[]> historyTableChanges,
            Map<TableId, Offset> tableStartupOffsets,
            Map<TableId, String> emittedBoundaryTransactionIds,
            Map<TableId, Long> pendingTableStartupTimestamps) {
        super(splitId);
        this.tableIds = capturedTables;
        this.startupOffset = startupOffset;
        this.stopOffset = stopOffset;
        this.completedSnapshotSplitInfos = completedSnapshotSplitInfos;
        this.checkpointTables = checkpointTables;
        this.historyTableChanges = historyTableChanges;
        this.tableStartupOffsets = tableStartupOffsets;
        this.emittedBoundaryTransactionIds =
                emittedBoundaryTransactionIds == null
                        ? new HashMap<>()
                        : new HashMap<>(emittedBoundaryTransactionIds);
        this.pendingTableStartupTimestamps =
                pendingTableStartupTimestamps == null
                        ? new HashMap<>()
                        : new HashMap<>(pendingTableStartupTimestamps);
    }

    /**
     * Returns the offsets restored tables had already been read up to, keyed by table.
     *
     * @return the per-table offsets, empty for splits restored from older checkpoints
     */
    public Map<TableId, Offset> getTableStartupOffsets() {
        return tableStartupOffsets == null ? Collections.emptyMap() : tableStartupOffsets;
    }

    public Set<TableId> getEmittedBoundaryTables() {
        return getEmittedBoundaryTransactionIds().keySet();
    }

    public Map<TableId, String> getEmittedBoundaryTransactionIds() {
        return emittedBoundaryTransactionIds == null
                ? Collections.emptyMap()
                : emittedBoundaryTransactionIds;
    }

    public Map<TableId, Long> getPendingTableStartupTimestamps() {
        return pendingTableStartupTimestamps == null
                ? Collections.emptyMap()
                : pendingTableStartupTimestamps;
    }

    /**
     * Returns restored checkpoint state limited to the tables captured by the current job.
     *
     * <p>The checkpoint schema stores {@link TablePath}s while split state uses Debezium {@link
     * TableId}s. The caller supplies the dialect-specific conversion so both forms use the same
     * namespace during restore.
     *
     * @param capturedTables table identifiers discovered for the current job configuration
     * @param tableIdConverter converts checkpoint table paths to discovered table identifiers
     * @return a copy of this split without state for tables no longer captured
     */
    public IncrementalSplit pruneTables(
            Collection<TableId> capturedTables, Function<TablePath, TableId> tableIdConverter) {
        Set<TableId> capturedTableSet = new HashSet<>(capturedTables);
        // Guard tableIds/completedSnapshotSplitInfos the same way checkpointTables and
        // historyTableChanges are guarded below: the 7-arg constructor accepts null for every
        // field here, so a restored split with a null list must be pruned to an empty list
        // instead of throwing an NPE during checkpoint recovery.
        List<TableId> filteredTableIds =
                tableIds == null
                        ? new ArrayList<>()
                        : tableIds.stream()
                                .filter(capturedTableSet::contains)
                                .collect(Collectors.toList());
        List<CompletedSnapshotSplitInfo> filteredCompletedSnapshotSplitInfos =
                completedSnapshotSplitInfos == null
                        ? new ArrayList<>()
                        : completedSnapshotSplitInfos.stream()
                                .filter(info -> capturedTableSet.contains(info.getTableId()))
                                .collect(Collectors.toList());
        List<CatalogTable> filteredCheckpointTables =
                checkpointTables == null
                        ? null
                        : checkpointTables.stream()
                                .filter(
                                        table ->
                                                capturedTableSet.contains(
                                                        tableIdConverter.apply(
                                                                table.getTablePath())))
                                .collect(Collectors.toList());
        Map<TableId, byte[]> filteredHistoryTableChanges =
                historyTableChanges == null
                        ? null
                        : historyTableChanges.entrySet().stream()
                                .filter(entry -> capturedTableSet.contains(entry.getKey()))
                                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Map<TableId, Offset> filteredTableStartupOffsets =
                getTableStartupOffsets().entrySet().stream()
                        .filter(entry -> capturedTableSet.contains(entry.getKey()))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Map<TableId, String> filteredEmittedBoundaryTransactionIds =
                getEmittedBoundaryTransactionIds().entrySet().stream()
                        .filter(entry -> capturedTableSet.contains(entry.getKey()))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Map<TableId, Long> filteredPendingTableStartupTimestamps =
                getPendingTableStartupTimestamps().entrySet().stream()
                        .filter(entry -> capturedTableSet.contains(entry.getKey()))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        IncrementalSplit prunedSplit =
                new IncrementalSplit(
                        splitId(),
                        filteredTableIds,
                        startupOffset,
                        stopOffset,
                        filteredCompletedSnapshotSplitInfos,
                        filteredCheckpointTables,
                        filteredHistoryTableChanges,
                        filteredTableStartupOffsets,
                        filteredEmittedBoundaryTransactionIds,
                        filteredPendingTableStartupTimestamps);
        // Keep compatibility with checkpoints created before table-level schema history.
        prunedSplit.checkpointDataType = checkpointDataType;
        return prunedSplit;
    }
}
