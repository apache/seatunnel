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

package org.apache.seatunnel.connectors.cdc.base.source.enumerator;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.split.CompletedSnapshotSplitInfo;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.relational.TableId;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkArgument;

/** Assigner for incremental split. */
public class IncrementalSplitAssigner<C extends SourceConfig> implements SplitAssigner {

    private static final Logger LOG = LoggerFactory.getLogger(IncrementalSplitAssigner.class);
    private static final String INCREMENTAL_SPLIT_ID_PREFIX = "incremental-split-";
    protected static final String INCREMENTAL_SPLIT_ID = INCREMENTAL_SPLIT_ID_PREFIX + "%d";

    private final SplitAssigner.Context<C> context;

    private final int incrementalParallelism;

    private final OffsetFactory offsetFactory;

    /**
     * Maximum watermark in SnapshotSplits per table. <br>
     * Used to delete information in completedSnapshotSplitInfos, reducing state size. <br>
     * Used to support Exactly-Once.
     */
    private final Map<TableId, Offset> tableWatermarks = new HashMap<>();

    /**
     * Offset each restored table had already been read up to. It is the startup offset of the split
     * the table was restored from, or a later offset that split still carried for the table. Unlike
     * {@link #tableWatermarks} it does not decide where an incremental split starts; it only tells
     * the reader which records of the table were already emitted. Used to support Exactly-Once.
     */
    private final Map<TableId, Offset> tableStartupOffsets = new HashMap<>();

    /**
     * Tables whose entry in {@link #tableStartupOffsets} comes from an already emitted record on a
     * dialect that supports exclusive record positioning, mapped to the dialect transaction
     * identifier (e.g. MySQL {@code source.gtid}, or empty string when non-GTID).
     */
    private final Map<TableId, String> emittedBoundaryTransactionIds = new HashMap<>();

    /**
     * Configured millisecond startup timestamps still pending for tables that have not yet emitted
     * a qualifying record after a mixed timestamp regrouping.
     */
    private final Map<TableId, Long> pendingTableStartupTimestamps = new HashMap<>();

    private boolean splitAssigned = false;

    private final List<IncrementalSplit> remainingSplits = new ArrayList<>();

    private final Map<String, IncrementalSplit> assignedSplits = new HashMap<>();

    /** Captured tables already covered by assigned or remaining incremental splits. */
    private final Set<TableId> assignedTables = new LinkedHashSet<>();

    /**
     * Tables returned via {@link #addSplits(Collection)} after initial split generation that still
     * need incremental splits created for them.
     */
    private final Set<TableId> pendingReturnedTables = new LinkedHashSet<>();

    private int nextSplitIndex = 0;

    private boolean startWithSnapshotMinimumOffset = true;
    private List<CatalogTable> checkpointTables;
    private Map<TableId, byte[]> historyTableChanges;

    /**
     * The startup offset resolved on fresh enumerator creation and reused after checkpoint restore.
     */
    private Offset startupOffset;

    /**
     * The stop offset resolved once when the snapshot phase completes ({@code stop.mode = latest}),
     * reused after checkpoint restore so that a restart does not re-resolve (and drift) it.
     */
    private Offset resolvedStopOffset;

    private final boolean restoredFromCheckpoint;

    public static int resolveIncrementalParallelism(
            int currentParallelism, int incrementalParallelism) {
        int normalizedIncremental = Math.max(1, incrementalParallelism);
        return currentParallelism > 0
                ? Math.min(normalizedIncremental, currentParallelism)
                : normalizedIncremental;
    }

    public IncrementalSplitAssigner(
            SplitAssigner.Context<C> context,
            int incrementalParallelism,
            OffsetFactory offsetFactory) {
        this.context = context;
        this.incrementalParallelism = Math.max(1, incrementalParallelism);
        this.offsetFactory = offsetFactory;
        this.restoredFromCheckpoint = false;
        StartupConfig startupConfig =
                context.getSourceConfig() == null
                        ? null
                        : context.getSourceConfig().getStartupConfig();
        this.startupOffset =
                startupConfig == null ? null : startupConfig.getStartupOffset(offsetFactory);
    }

    public IncrementalSplitAssigner(
            SplitAssigner.Context<C> context,
            int incrementalParallelism,
            OffsetFactory offsetFactory,
            IncrementalPhaseState checkpointState) {
        this.context = context;
        this.incrementalParallelism = Math.max(1, incrementalParallelism);
        this.offsetFactory = offsetFactory;
        this.restoredFromCheckpoint = true;
        this.startupOffset = checkpointState == null ? null : checkpointState.getStartupOffset();
        this.resolvedStopOffset = checkpointState == null ? null : checkpointState.getStopOffset();
        this.splitAssigned = checkpointState != null && checkpointState.isSplitAssigned();
        if (checkpointState != null) {
            for (IncrementalSplit split : checkpointState.getRemainingSplits()) {
                IncrementalSplit retainedSplit = pruneSplitTables(split, Collections.emptySet());
                if (retainedSplit != null) {
                    remainingSplits.add(retainedSplit);
                }
            }
            if (checkpointState.isAssignedTablesCheckpointed()) {
                checkpointState.getAssignedTables().stream()
                        .filter(context.getCapturedTables()::contains)
                        .forEach(assignedTables::add);
            } else if (splitAssigned) {
                assignedTables.addAll(context.getCapturedTables());
            }
            if (!remainingSplits.isEmpty()) {
                this.splitAssigned = true;
                for (IncrementalSplit split : remainingSplits) {
                    if (split.getTableIds() != null) {
                        assignedTables.addAll(split.getTableIds());
                    }
                }
            }
            this.nextSplitIndex = resolveRestoredNextSplitIndex(checkpointState);
        }
    }

    @Override
    public void open() {}

    @Override
    public Optional<SourceSplitBase> getNext() {
        if (splitAssigned) {
            planPendingIncrementalSplits();
        }
        if (!remainingSplits.isEmpty()) {
            // return remaining splits firstly
            Iterator<IncrementalSplit> iterator = remainingSplits.iterator();
            IncrementalSplit split = iterator.next();
            iterator.remove();
            assignedSplits.put(split.splitId(), split);
            return Optional.of(split);
        }
        if (splitAssigned) {
            return Optional.empty();
        }
        List<IncrementalSplit> incrementalSplits =
                createIncrementalSplits(startWithSnapshotMinimumOffset);
        incrementalSplits.forEach(split -> assignedTables.addAll(split.getTableIds()));
        remainingSplits.addAll(incrementalSplits);
        splitAssigned = true;
        return getNext();
    }

    private void planPendingIncrementalSplits() {
        Set<TableId> tablesToCreate = getPendingTablesToAssign();
        if (tablesToCreate.isEmpty() && remainingSplits.isEmpty()) {
            return;
        }
        int capacity = availableIncrementalParallelism();
        boolean needsRegroup =
                remainingSplits.size() > capacity
                        || (!tablesToCreate.isEmpty()
                                && !remainingSplits.isEmpty()
                                && remainingSplits.size() >= capacity);
        if (!needsRegroup && tablesToCreate.isEmpty()) {
            return;
        }
        SplitCreationInputs inputs = new SplitCreationInputs(this);
        Set<TableId> tablesToAssign = new LinkedHashSet<>();
        int[] nextIndexRef = new int[] {nextSplitIndex};
        Set<String> usedSplitIds;
        int maxSplits;
        if (needsRegroup) {
            inputs.regrouping = true;
            for (IncrementalSplit queuedSplit : remainingSplits) {
                inputs.absorbQueuedSplit(queuedSplit, context, tablesToAssign);
            }
            tablesToAssign.addAll(tablesToCreate);
            if (tablesToAssign.isEmpty()) {
                remainingSplits.clear();
                pendingReturnedTables.clear();
                return;
            }
            usedSplitIds = collectUsedSplitIds(Collections.emptyList());
            maxSplits = capacity;
        } else {
            tablesToAssign.addAll(tablesToCreate);
            usedSplitIds = collectUsedSplitIds(remainingSplits);
            maxSplits = capacity - remainingSplits.size();
        }
        List<IncrementalSplit> createdSplits =
                createIncrementalSplitsForTables(
                        tablesToAssign, inputs, usedSplitIds, nextIndexRef, maxSplits);
        // Commit only after split creation succeeds so failures leave live state intact.
        inputs.commitTo(this, context);
        nextSplitIndex = nextIndexRef[0];
        pendingReturnedTables.clear();
        assignedTables.addAll(tablesToAssign);
        if (needsRegroup) {
            remainingSplits.clear();
        }
        remainingSplits.addAll(createdSplits);
    }

    private int availableIncrementalParallelism() {
        int occupied = assignedSplits.size() + countExternallyAssignedTables();
        return Math.max(1, incrementalParallelism - occupied);
    }

    /**
     * Conservatively counts assigned tables held outside the enumerator (neither in {@link
     * #assignedSplits} nor {@link #remainingSplits} nor {@link #pendingReturnedTables}). Because
     * {@link IncrementalPhaseState} records assigned tables rather than external split count, using
     * the untracked table count avoids overestimating free reader slots.
     */
    private int countExternallyAssignedTables() {
        if (assignedTables.isEmpty()) {
            return 0;
        }
        Set<TableId> untracked = getRemainingTables();
        untracked.retainAll(assignedTables);
        untracked.removeAll(pendingReturnedTables);
        return untracked.size();
    }

    /** Indicates there is no more splits available in this assigner. */
    public boolean noMoreSplits() {
        return (splitAssigned || getRemainingTables().isEmpty())
                && remainingSplits.isEmpty()
                && getPendingTablesToAssign().isEmpty();
    }

    private Set<TableId> getPendingTablesToAssign() {
        Set<TableId> tables = new LinkedHashSet<>(pendingReturnedTables);
        Set<TableId> uncoveredTables = new LinkedHashSet<>(context.getCapturedTables());
        uncoveredTables.removeAll(assignedTables);
        tables.addAll(uncoveredTables);
        return tables;
    }

    private Set<TableId> getRemainingTables() {
        Set<TableId> allTables = new HashSet<>(context.getCapturedTables());
        assignedSplits
                .values()
                .forEach(
                        split -> {
                            if (split.getTableIds() != null) {
                                split.getTableIds().forEach(allTables::remove);
                            }
                        });
        remainingSplits.forEach(
                split -> {
                    if (split.getTableIds() != null) {
                        split.getTableIds().forEach(allTables::remove);
                    }
                });
        return allTables;
    }

    @Override
    public boolean waitingForCompletedSplits() {
        return false;
    }

    @Override
    public void onCompletedSplits(List<SnapshotSplitWatermark> completedSplitWatermarks) {
        // do nothing
        completedSplitWatermarks.forEach(
                watermark ->
                        context.getSplitCompletedOffsets().put(watermark.getSplitId(), watermark));
    }

    @Override
    public void addSplits(Collection<SourceSplitBase> splits) {
        if (splits.isEmpty()) {
            return;
        }
        Set<TableId> returnedTables = new LinkedHashSet<>();
        // we don't store the split, but will re-create incremental split later
        splits.stream()
                .map(SourceSplitBase::asIncrementalSplit)
                .forEach(
                        incrementalSplit -> {
                            assignedSplits.remove(incrementalSplit.splitId());
                            nextSplitIndex =
                                    Math.max(
                                            nextSplitIndex,
                                            parseSplitIndex(incrementalSplit.splitId()) + 1);
                            Offset startupOffset = incrementalSplit.getStartupOffset();
                            List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos =
                                    incrementalSplit.getCompletedSnapshotSplitInfos();
                            if (completedSnapshotSplitInfos != null) {
                                for (CompletedSnapshotSplitInfo info :
                                        completedSnapshotSplitInfos) {
                                    if (!context.getCapturedTables().contains(info.getTableId())) {
                                        continue;
                                    }
                                    context.getSplitCompletedOffsets()
                                            .put(info.getSplitId(), info.getWatermark());
                                    context.getAssignedSnapshotSplit()
                                            .put(info.getSplitId(), info.asSnapshotSplit());
                                }
                            }
                            List<TableId> splitTables = incrementalSplit.getTableIds();
                            Map<TableId, String> splitEmittedTxIds =
                                    incrementalSplit.getEmittedBoundaryTransactionIds();
                            Map<TableId, Long> splitPendingTimestamps =
                                    incrementalSplit.getPendingTableStartupTimestamps();
                            Set<TableId> splitOwnedTables = new HashSet<>();
                            if (splitTables != null) {
                                for (TableId tableId : splitTables) {
                                    if (!context.getCapturedTables().contains(tableId)) {
                                        continue;
                                    }
                                    splitOwnedTables.add(tableId);
                                    returnedTables.add(tableId);
                                    pendingReturnedTables.add(tableId);
                                    tableWatermarks.put(tableId, startupOffset);
                                    Offset perTableOffset =
                                            incrementalSplit.getTableStartupOffsets().get(tableId);
                                    Offset restoredTableOffset =
                                            laterOf(startupOffset, perTableOffset);
                                    tableStartupOffsets.put(tableId, restoredTableOffset);
                                    boolean boundaryMatchesEmittedSource =
                                            perTableOffset != null
                                                    ? restoredTableOffset != null
                                                            && restoredTableOffset.equals(
                                                                    perTableOffset)
                                                    : restoredTableOffset != null
                                                            && restoredTableOffset.equals(
                                                                    startupOffset);
                                    if (splitEmittedTxIds.containsKey(tableId)
                                            && boundaryMatchesEmittedSource
                                            && restoredTableOffset.supportsRecordBoundary()) {
                                        emittedBoundaryTransactionIds.put(
                                                tableId, splitEmittedTxIds.get(tableId));
                                    } else {
                                        emittedBoundaryTransactionIds.remove(tableId);
                                    }
                                    Long pendingTs = splitPendingTimestamps.get(tableId);
                                    if (pendingTs != null && pendingTs >= 0L) {
                                        pendingTableStartupTimestamps.put(tableId, pendingTs);
                                    } else {
                                        pendingTableStartupTimestamps.remove(tableId);
                                    }
                                }
                            }
                            if (this.startupOffset == null
                                    && !usesConfiguredStartupOffset(context.getSourceConfig())) {
                                this.startupOffset = startupOffset;
                            }
                            // Mirror the startupOffset restoration for the resolved latest
                            // stop offset: a checkpoint written before the stopOffset field
                            // existed has none, so on restore the re-created incremental
                            // split carries the previously resolved stop offset. Reuse it
                            // here instead of re-resolving (and drifting) at split creation.
                            // If several splits with already-diverged stop offsets are handed
                            // back in the same call, the first one processed wins (they can
                            // only diverge in the same narrow legacy-checkpoint upgrade case).
                            if (resolvedStopOffset == null
                                    && isLatestStopMode(context.getSourceConfig())
                                    && incrementalSplit.getStopOffset() != null) {
                                resolvedStopOffset = incrementalSplit.getStopOffset();
                            }
                            checkpointTables =
                                    mergeCheckpointTables(
                                            checkpointTables,
                                            incrementalSplit.getCheckpointTables(),
                                            splitOwnedTables);
                            historyTableChanges =
                                    mergeHistoryTableChanges(
                                            historyTableChanges,
                                            incrementalSplit.getHistoryTableChanges(),
                                            context.getCapturedTables(),
                                            splitOwnedTables);
                        });
        if (!returnedTables.isEmpty()) {
            this.splitAssigned = true;
            this.assignedTables.addAll(returnedTables);
            pruneReturnedTablesFromRemainingSplits(returnedTables);
        }
        if (!tableWatermarks.isEmpty()) {
            this.startWithSnapshotMinimumOffset = false;
        }
    }

    @Override
    public IncrementalPhaseState snapshotState(long checkpointId) {
        List<IncrementalSplit> checkpointRemainingSplits = new ArrayList<>(remainingSplits);
        int[] snapshotNextIndex = new int[] {nextSplitIndex};
        if (!pendingReturnedTables.isEmpty()) {
            checkpointRemainingSplits.addAll(
                    createIncrementalSplitsForTables(
                            new LinkedHashSet<>(pendingReturnedTables),
                            new SplitCreationInputs(this),
                            collectUsedSplitIds(checkpointRemainingSplits),
                            snapshotNextIndex,
                            availableIncrementalParallelism()));
        }
        return new IncrementalPhaseState(
                startupOffset,
                resolvedStopOffset,
                splitAssigned,
                checkpointRemainingSplits,
                assignedTables,
                snapshotNextIndex[0]);
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        // nothing to do
    }

    // ------------------------------------------------------------------------------------------

    public List<IncrementalSplit> createIncrementalSplits(boolean startWithSnapshotMinimumOffset) {
        SplitCreationInputs inputs = new SplitCreationInputs(this);
        inputs.startWithSnapshotMinimumOffset = startWithSnapshotMinimumOffset;
        int[] nextIndexRef = new int[] {nextSplitIndex};
        List<IncrementalSplit> splits =
                createIncrementalSplitsForTables(
                        getRemainingTables(),
                        inputs,
                        collectUsedSplitIds(remainingSplits),
                        nextIndexRef,
                        incrementalParallelism);
        inputs.commitTo(this, context);
        nextSplitIndex = nextIndexRef[0];
        return splits;
    }

    private List<IncrementalSplit> createIncrementalSplitsForTables(
            Set<TableId> tables,
            SplitCreationInputs inputs,
            Set<String> usedSplitIds,
            int[] nextIndexRef,
            int maxSplits) {
        List<TableId>[] capturedTables = new List[maxSplits];
        int i = 0;
        for (TableId tableId : tables) {
            int index = i % maxSplits;
            if (capturedTables[index] == null) {
                capturedTables[index] = new ArrayList<>();
            }
            capturedTables[index].add(tableId);
            i++;
        }
        List<IncrementalSplit> incrementalSplits = new ArrayList<>();
        for (List<TableId> capturedTable : capturedTables) {
            if (capturedTable == null || capturedTable.isEmpty()) {
                continue;
            }
            int splitIndex = allocateSplitIndex(nextIndexRef, usedSplitIds);
            incrementalSplits.add(createIncrementalSplit(capturedTable, splitIndex, inputs));
        }
        return incrementalSplits;
    }

    private Set<String> collectUsedSplitIds(Collection<IncrementalSplit> queuedSplits) {
        Set<String> usedSplitIds = new HashSet<>(assignedSplits.keySet());
        queuedSplits.forEach(split -> usedSplitIds.add(split.splitId()));
        return usedSplitIds;
    }

    private int allocateSplitIndex(int[] nextIndexRef, Set<String> usedSplitIds) {
        int candidate = nextIndexRef[0];
        while (!usedSplitIds.add(String.format(INCREMENTAL_SPLIT_ID, candidate))) {
            candidate++;
        }
        nextIndexRef[0] = candidate + 1;
        return candidate;
    }

    private int resolveRestoredNextSplitIndex(IncrementalPhaseState checkpointState) {
        int nextIndex = Math.max(0, checkpointState.getNextSplitIndex());
        for (IncrementalSplit split : checkpointState.getRemainingSplits()) {
            nextIndex = Math.max(nextIndex, parseSplitIndex(split.splitId()) + 1);
        }
        if (splitAssigned && checkpointState.getNextSplitIndex() <= 0) {
            nextIndex =
                    Math.max(nextIndex, Math.max(incrementalParallelism, assignedTables.size()));
        }
        return nextIndex;
    }

    private static int parseSplitIndex(String splitId) {
        if (splitId == null || !splitId.startsWith(INCREMENTAL_SPLIT_ID_PREFIX)) {
            return -1;
        }
        try {
            return Integer.parseInt(splitId.substring(INCREMENTAL_SPLIT_ID_PREFIX.length()));
        } catch (NumberFormatException ignored) {
            return -1;
        }
    }

    private void pruneReturnedTablesFromRemainingSplits(Set<TableId> returnedTables) {
        List<IncrementalSplit> updatedRemaining = new ArrayList<>(remainingSplits.size());
        for (IncrementalSplit split : remainingSplits) {
            IncrementalSplit pruned = pruneSplitTables(split, returnedTables);
            if (pruned != null) {
                updatedRemaining.add(pruned);
            }
        }
        remainingSplits.clear();
        remainingSplits.addAll(updatedRemaining);
    }

    private IncrementalSplit pruneSplitTables(IncrementalSplit split, Set<TableId> tablesToRemove) {
        List<TableId> originalTables = split.getTableIds();
        if (originalTables == null || originalTables.isEmpty()) {
            return split;
        }
        List<TableId> keptTables =
                originalTables.stream()
                        .filter(context.getCapturedTables()::contains)
                        .filter(tableId -> !tablesToRemove.contains(tableId))
                        .collect(Collectors.toList());
        if (keptTables.size() == originalTables.size()) {
            return split;
        }
        if (keptTables.isEmpty()) {
            return null;
        }
        Set<TableId> keptTableSet = new HashSet<>(keptTables);
        List<CompletedSnapshotSplitInfo> keptCompletedSnapshotSplitInfos =
                split.getCompletedSnapshotSplitInfos() == null
                        ? new ArrayList<>()
                        : split.getCompletedSnapshotSplitInfos().stream()
                                .filter(info -> keptTableSet.contains(info.getTableId()))
                                .collect(Collectors.toList());
        Map<TableId, byte[]> keptHistoryTableChanges =
                split.getHistoryTableChanges() == null
                        ? null
                        : split.getHistoryTableChanges().entrySet().stream()
                                .filter(entry -> keptTableSet.contains(entry.getKey()))
                                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Map<TableId, Offset> keptTableStartupOffsets =
                split.getTableStartupOffsets().entrySet().stream()
                        .filter(entry -> keptTableSet.contains(entry.getKey()))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Map<TableId, String> keptEmittedBoundaryTxIds =
                split.getEmittedBoundaryTransactionIds().entrySet().stream()
                        .filter(entry -> keptTableSet.contains(entry.getKey()))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Map<TableId, Long> keptPendingTableStartupTimestamps =
                split.getPendingTableStartupTimestamps().entrySet().stream()
                        .filter(entry -> keptTableSet.contains(entry.getKey()))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        return new IncrementalSplit(
                split.splitId(),
                keptTables,
                split.getStartupOffset(),
                split.getStopOffset(),
                keptCompletedSnapshotSplitInfos,
                split.getCheckpointTables(),
                keptHistoryTableChanges,
                keptTableStartupOffsets,
                keptEmittedBoundaryTxIds,
                keptPendingTableStartupTimestamps);
    }

    private IncrementalSplit createIncrementalSplit(
            List<TableId> capturedTables, int index, SplitCreationInputs inputs) {
        C sourceConfig = context.getSourceConfig();
        Map<String, SnapshotSplit> assignedSnapshotSplits =
                inputs.mergedAssignedSnapshotSplits(context);
        final List<SnapshotSplit> assignedSnapshotSplit =
                assignedSnapshotSplits.values().stream()
                        .filter(split -> capturedTables.contains(split.getTableId()))
                        .sorted(Comparator.comparing(SourceSplitBase::splitId))
                        .collect(Collectors.toList());

        Map<String, SnapshotSplitWatermark> splitCompletedOffsets =
                context.getSplitCompletedOffsets();
        final List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos = new ArrayList<>();
        Set<TableId> tablesWithSnapshotSplits = new HashSet<>();
        Offset minOffset = null;
        for (SnapshotSplit split : assignedSnapshotSplit) {
            tablesWithSnapshotSplits.add(split.getTableId());
            SnapshotSplitWatermark splitWatermark =
                    splitCompletedOffsets.getOrDefault(
                            split.splitId(),
                            inputs.extraSplitCompletedOffsets.get(split.splitId()));
            if (inputs.startWithSnapshotMinimumOffset
                    || !inputs.tableWatermarks.containsKey(split.getTableId())) {
                Offset splitOffset =
                        sourceConfig.isExactlyOnce()
                                ? splitWatermark.getHighWatermark()
                                : splitWatermark.getLowWatermark();
                if (minOffset == null || isBefore(splitOffset, minOffset)) {
                    minOffset = splitOffset;
                    LOG.debug(
                            "Find the min offset {} of change log in split {}",
                            splitOffset,
                            splitWatermark);
                }
            }
            completedSnapshotSplitInfos.add(
                    new CompletedSnapshotSplitInfo(
                            split.splitId(),
                            split.getTableId(),
                            split.getSplitKeyType(),
                            split.getSplitStart(),
                            split.getSplitEnd(),
                            splitWatermark));
        }
        boolean usesIncrementalStartupOffset =
                inputs.regrouping
                        && sourceConfig != null
                        && sourceConfig.getStartupConfig() != null
                        && sourceConfig.getStartupConfig().getStartupMode() != StartupMode.INITIAL
                        && sourceConfig.getStartupConfig().getStartupMode()
                                != StartupMode.SNAPSHOT_ONLY;
        boolean hasTableNeedingStartupOffset = false;
        for (TableId tableId : capturedTables) {
            Offset watermark = inputs.tableWatermarks.get(tableId);
            if (watermark != null) {
                if (minOffset == null || isBefore(watermark, minOffset)) {
                    minOffset = watermark;
                    LOG.debug(
                            "Find the min offset {} of change log in table-watermarks {}",
                            watermark,
                            tableId);
                }
            } else if (usesIncrementalStartupOffset
                    && !tablesWithSnapshotSplits.contains(tableId)) {
                hasTableNeedingStartupOffset = true;
            }
        }
        if ((minOffset == null || hasTableNeedingStartupOffset) && inputs.startupOffset == null) {
            if (restoredFromCheckpoint
                    && sourceConfig.getStartupConfig().getStartupMode()
                            == StartupMode.COMMITTED_OFFSET) {
                throw new IllegalStateException(
                        "The restored committed-offset checkpoint does not contain its startup offset");
            }
            inputs.startupOffset = sourceConfig.getStartupConfig().getStartupOffset(offsetFactory);
        } else if (hasTableNeedingStartupOffset
                && sourceConfig != null
                && sourceConfig.getStartupConfig() != null
                && sourceConfig.getStartupConfig().getStartupMode() == StartupMode.TIMESTAMP
                && inputs.startupOffset != null) {
            Offset configuredStartupOffset =
                    sourceConfig.getStartupConfig().getStartupOffset(offsetFactory);
            if (configuredStartupOffset != null
                    && isBefore(configuredStartupOffset, inputs.startupOffset)) {
                inputs.startupOffset = configuredStartupOffset;
            }
        }
        if (hasTableNeedingStartupOffset
                && inputs.startupOffset != null
                && (minOffset == null || isBefore(inputs.startupOffset, minOffset))) {
            minOffset = inputs.startupOffset;
        }
        Offset incrementalSplitStartOffset = minOffset != null ? minOffset : inputs.startupOffset;
        // Restored tables from different splits can be regrouped into this split, which starts at
        // the earliest of their offsets. Keep the offset of every table that was already read
        // further, so the reader does not emit those records a second time.
        Map<TableId, Offset> splitTableStartupOffsets = new HashMap<>();
        Map<TableId, String> splitEmittedBoundaryTxIds = new HashMap<>();
        Map<TableId, Long> splitPendingTableStartupTimestamps = new HashMap<>();
        for (TableId tableId : capturedTables) {
            Offset tableStartupOffset = inputs.tableStartupOffsets.get(tableId);
            boolean emitted = inputs.emittedBoundaryTransactionIds.containsKey(tableId);
            String emittedTxId = inputs.emittedBoundaryTransactionIds.get(tableId);
            if (tableStartupOffset == null
                    && usesIncrementalStartupOffset
                    && !tablesWithSnapshotSplits.contains(tableId)
                    && !inputs.tableWatermarks.containsKey(tableId)) {
                tableStartupOffset = inputs.startupOffset;
                emitted = false;
                emittedTxId = null;
            }
            if (tableStartupOffset != null
                    && incrementalSplitStartOffset != null
                    && isAfter(tableStartupOffset, incrementalSplitStartOffset)) {
                splitTableStartupOffsets.put(tableId, tableStartupOffset);
                if (emitted && tableStartupOffset.supportsRecordBoundary()) {
                    splitEmittedBoundaryTxIds.put(tableId, emittedTxId);
                }
            } else if (emitted
                    && tableStartupOffset != null
                    && incrementalSplitStartOffset != null
                    && tableStartupOffset.supportsRecordBoundary()
                    && tableStartupOffset.equals(incrementalSplitStartOffset)) {
                splitEmittedBoundaryTxIds.put(tableId, emittedTxId);
            }
            Long pendingTs = inputs.pendingTableStartupTimestamps.get(tableId);
            if (pendingTs != null && pendingTs >= 0L) {
                splitPendingTableStartupTimestamps.put(tableId, pendingTs);
            }
        }
        if (sourceConfig != null
                && sourceConfig.getStartupConfig() != null
                && sourceConfig.getStartupConfig().getStartupMode() == StartupMode.TIMESTAMP
                && incrementalSplitStartOffset != null
                && incrementalSplitStartOffset.isTimestampOffset()
                && !splitTableStartupOffsets.isEmpty()) {
            Long configuredTs = sourceConfig.getStartupConfig().getTimestamp();
            if (configuredTs != null && configuredTs >= 0L) {
                for (TableId tableId : capturedTables) {
                    if (!splitTableStartupOffsets.containsKey(tableId)) {
                        splitPendingTableStartupTimestamps.putIfAbsent(tableId, configuredTs);
                    }
                }
            }
        }
        // stop.mode=latest: resolve the stop offset exactly once here, at the first
        // incremental split creation, and reuse the same value for every subsequent split
        // and for the checkpoint. This is the single authoritative resolution point (the
        // split handed to the reader and the checkpointed value can never diverge, so a
        // restore cannot silently move the stop boundary). Other stop modes keep the
        // split's configured offset from StopConfig.
        if (inputs.resolvedStopOffset == null && isLatestStopMode(sourceConfig)) {
            // The latest() resolution opens a fresh JDBC connection to query the current
            // binlog position; a transient failure at this exact snapshot-to-incremental
            // transition point must not fail the whole job, so retry with a short backoff
            // (mirrors the connection-factory retry pattern).
            inputs.resolvedStopOffset = resolveLatestStopOffsetWithRetry(sourceConfig);
            LOG.info(
                    "stop.mode=latest: resolved stop offset {} at incremental split creation",
                    inputs.resolvedStopOffset);
        }
        Offset incrementalSplitStopOffset =
                inputs.resolvedStopOffset != null
                        ? inputs.resolvedStopOffset
                        : sourceConfig.getStopConfig().getStopOffset(offsetFactory);
        return new IncrementalSplit(
                String.format(INCREMENTAL_SPLIT_ID, index),
                capturedTables,
                incrementalSplitStartOffset,
                incrementalSplitStopOffset,
                completedSnapshotSplitInfos,
                inputs.checkpointTables == null ? null : new ArrayList<>(inputs.checkpointTables),
                inputs.historyTableChanges == null
                        ? null
                        : new HashMap<>(inputs.historyTableChanges),
                splitTableStartupOffsets,
                splitEmittedBoundaryTxIds,
                splitPendingTableStartupTimestamps);
    }

    private static boolean isLatestStopMode(SourceConfig sourceConfig) {
        return sourceConfig != null
                && sourceConfig.getStopConfig() != null
                && sourceConfig.getStopConfig().getStopMode() == StopMode.LATEST;
    }

    private static boolean usesConfiguredStartupOffset(SourceConfig sourceConfig) {
        if (sourceConfig == null || sourceConfig.getStartupConfig() == null) {
            return false;
        }
        StartupMode mode = sourceConfig.getStartupConfig().getStartupMode();
        return mode == StartupMode.SPECIFIC || mode == StartupMode.TIMESTAMP;
    }

    private static boolean isOwnedCatalogTable(CatalogTable table, Set<TableId> ownedTables) {
        TableId fullId =
                new TableId(
                        table.getTableId().getDatabaseName(),
                        table.getTableId().getSchemaName(),
                        table.getTableId().getTableName());
        if (ownedTables.contains(fullId)) {
            return true;
        }
        return table.getTableId().getSchemaName() != null
                && ownedTables.contains(
                        new TableId(
                                "",
                                table.getTableId().getSchemaName(),
                                table.getTableId().getTableName()));
    }

    private static List<CatalogTable> mergeCheckpointTables(
            List<CatalogTable> existing, List<CatalogTable> incoming, Set<TableId> ownedTables) {
        if (incoming == null || incoming.isEmpty()) {
            return existing;
        }
        if (existing == null || existing.isEmpty()) {
            return new ArrayList<>(incoming);
        }
        Map<TablePath, CatalogTable> byPath = new LinkedHashMap<>();
        for (CatalogTable table : existing) {
            if (table != null) {
                byPath.put(table.getTablePath(), table);
            }
        }
        for (CatalogTable table : incoming) {
            if (table == null) {
                continue;
            }
            if (isOwnedCatalogTable(table, ownedTables)) {
                byPath.put(table.getTablePath(), table);
            } else {
                byPath.putIfAbsent(table.getTablePath(), table);
            }
        }
        return new ArrayList<>(byPath.values());
    }

    private static Map<TableId, byte[]> mergeHistoryTableChanges(
            Map<TableId, byte[]> existing,
            Map<TableId, byte[]> incoming,
            Set<TableId> capturedTables,
            Set<TableId> ownedTables) {
        if (incoming == null) {
            return existing;
        }
        if (incoming.isEmpty()) {
            return existing != null ? existing : new HashMap<>();
        }
        Map<TableId, byte[]> merged = existing == null ? new HashMap<>() : new HashMap<>(existing);
        for (Map.Entry<TableId, byte[]> entry : incoming.entrySet()) {
            if (!capturedTables.contains(entry.getKey())) {
                continue;
            }
            if (ownedTables.contains(entry.getKey())) {
                merged.put(entry.getKey(), entry.getValue());
            } else {
                merged.putIfAbsent(entry.getKey(), entry.getValue());
            }
        }
        return merged;
    }

    private static final class SplitCreationInputs {
        private final Map<TableId, Offset> tableWatermarks;
        private final Map<TableId, Offset> tableStartupOffsets;
        private final Map<TableId, String> emittedBoundaryTransactionIds;
        private final Map<TableId, Long> pendingTableStartupTimestamps;
        private final Map<String, SnapshotSplit> extraAssignedSnapshotSplits = new HashMap<>();
        private final Map<String, SnapshotSplitWatermark> extraSplitCompletedOffsets =
                new HashMap<>();
        private boolean regrouping;
        private boolean startWithSnapshotMinimumOffset;
        private Offset startupOffset;
        private Offset resolvedStopOffset;
        private List<CatalogTable> checkpointTables;
        private Map<TableId, byte[]> historyTableChanges;

        private <C extends SourceConfig> SplitCreationInputs(IncrementalSplitAssigner<C> assigner) {
            this.tableWatermarks = new HashMap<>(assigner.tableWatermarks);
            this.tableStartupOffsets = new HashMap<>(assigner.tableStartupOffsets);
            this.emittedBoundaryTransactionIds =
                    new HashMap<>(assigner.emittedBoundaryTransactionIds);
            this.pendingTableStartupTimestamps =
                    new HashMap<>(assigner.pendingTableStartupTimestamps);
            this.startWithSnapshotMinimumOffset = assigner.startWithSnapshotMinimumOffset;
            this.startupOffset = assigner.startupOffset;
            this.resolvedStopOffset = assigner.resolvedStopOffset;
            this.checkpointTables = assigner.checkpointTables;
            this.historyTableChanges = assigner.historyTableChanges;
        }

        private <C extends SourceConfig> void absorbQueuedSplit(
                IncrementalSplit queuedSplit,
                SplitAssigner.Context<C> context,
                Set<TableId> tablesToRegroup) {
            Offset splitStartupOffset = queuedSplit.getStartupOffset();
            List<CompletedSnapshotSplitInfo> completedInfos =
                    queuedSplit.getCompletedSnapshotSplitInfos();
            if (completedInfos != null) {
                for (CompletedSnapshotSplitInfo info : completedInfos) {
                    if (!context.getCapturedTables().contains(info.getTableId())) {
                        continue;
                    }
                    extraSplitCompletedOffsets.putIfAbsent(info.getSplitId(), info.getWatermark());
                    extraAssignedSnapshotSplits.putIfAbsent(
                            info.getSplitId(), info.asSnapshotSplit());
                }
            }
            List<TableId> splitTables = queuedSplit.getTableIds();
            Map<TableId, String> splitEmittedTxIds = queuedSplit.getEmittedBoundaryTransactionIds();
            Map<TableId, Long> splitPendingTimestamps =
                    queuedSplit.getPendingTableStartupTimestamps();
            Set<TableId> splitOwnedTables =
                    splitTables == null ? Collections.emptySet() : new HashSet<>(splitTables);
            if (splitTables != null) {
                for (TableId tableId : splitTables) {
                    tablesToRegroup.add(tableId);
                    if (splitStartupOffset != null) {
                        tableWatermarks.putIfAbsent(tableId, splitStartupOffset);
                    }
                    boolean hadExistingBoundary =
                            tableStartupOffsets.containsKey(tableId)
                                    || pendingTableStartupTimestamps.containsKey(tableId);
                    Offset perTableOffset = queuedSplit.getTableStartupOffsets().get(tableId);
                    Offset restoredTableOffset = laterOf(splitStartupOffset, perTableOffset);
                    if (!hadExistingBoundary) {
                        if (restoredTableOffset != null) {
                            tableStartupOffsets.put(tableId, restoredTableOffset);
                            boolean boundaryMatchesEmittedSource =
                                    perTableOffset != null
                                            ? restoredTableOffset.equals(perTableOffset)
                                            : restoredTableOffset.equals(splitStartupOffset);
                            if (splitEmittedTxIds.containsKey(tableId)
                                    && boundaryMatchesEmittedSource
                                    && restoredTableOffset.supportsRecordBoundary()) {
                                emittedBoundaryTransactionIds.put(
                                        tableId, splitEmittedTxIds.get(tableId));
                            }
                        }
                        Long pendingTs = splitPendingTimestamps.get(tableId);
                        if (pendingTs != null && pendingTs >= 0L) {
                            pendingTableStartupTimestamps.put(tableId, pendingTs);
                        }
                    }
                }
            }
            if (this.startupOffset == null
                    && !usesConfiguredStartupOffset(context.getSourceConfig())) {
                this.startupOffset = splitStartupOffset;
            } else if (splitStartupOffset != null
                    && splitStartupOffset.isTimestampOffset()
                    && this.startupOffset != null
                    && isBefore(splitStartupOffset, this.startupOffset)) {
                this.startupOffset = splitStartupOffset;
            }
            if (this.resolvedStopOffset == null
                    && isLatestStopMode(context.getSourceConfig())
                    && queuedSplit.getStopOffset() != null) {
                this.resolvedStopOffset = queuedSplit.getStopOffset();
            }
            this.checkpointTables =
                    mergeCheckpointTables(
                            this.checkpointTables,
                            queuedSplit.getCheckpointTables(),
                            splitOwnedTables);
            this.historyTableChanges =
                    mergeHistoryTableChanges(
                            this.historyTableChanges,
                            queuedSplit.getHistoryTableChanges(),
                            context.getCapturedTables(),
                            splitOwnedTables);
            if (!this.tableWatermarks.isEmpty()) {
                this.startWithSnapshotMinimumOffset = false;
            }
        }

        private <C extends SourceConfig> Map<String, SnapshotSplit> mergedAssignedSnapshotSplits(
                SplitAssigner.Context<C> context) {
            if (extraAssignedSnapshotSplits.isEmpty()) {
                return context.getAssignedSnapshotSplit();
            }
            Map<String, SnapshotSplit> merged = new HashMap<>(extraAssignedSnapshotSplits);
            merged.putAll(context.getAssignedSnapshotSplit());
            return merged;
        }

        private <C extends SourceConfig> void commitTo(
                IncrementalSplitAssigner<C> assigner, SplitAssigner.Context<C> context) {
            extraSplitCompletedOffsets.forEach(context.getSplitCompletedOffsets()::putIfAbsent);
            extraAssignedSnapshotSplits.forEach(context.getAssignedSnapshotSplit()::putIfAbsent);
            assigner.tableWatermarks.clear();
            assigner.tableWatermarks.putAll(tableWatermarks);
            assigner.tableStartupOffsets.clear();
            assigner.tableStartupOffsets.putAll(tableStartupOffsets);
            assigner.emittedBoundaryTransactionIds.clear();
            assigner.emittedBoundaryTransactionIds.putAll(emittedBoundaryTransactionIds);
            assigner.pendingTableStartupTimestamps.clear();
            assigner.pendingTableStartupTimestamps.putAll(pendingTableStartupTimestamps);
            assigner.startWithSnapshotMinimumOffset = startWithSnapshotMinimumOffset;
            assigner.startupOffset = startupOffset;
            assigner.resolvedStopOffset = resolvedStopOffset;
            assigner.checkpointTables = checkpointTables;
            assigner.historyTableChanges = historyTableChanges;
        }
    }

    private static boolean isBefore(Offset offset, Offset other) {
        return !offset.equals(other) && offset.isBefore(other);
    }

    private static boolean isAfter(Offset offset, Offset other) {
        return !offset.equals(other) && offset.isAfter(other);
    }

    private static Offset laterOf(Offset offset, Offset other) {
        if (offset == null) {
            return other;
        }
        return other != null && isAfter(other, offset) ? other : offset;
    }

    @VisibleForTesting
    void setSplitAssigned(boolean assigned) {
        this.splitAssigned = assigned;
    }

    public boolean completedSnapshotPhase(List<TableId> tableIds) {
        checkArgument(splitAssigned && noMoreSplits());

        for (String splitKey : new ArrayList<>(context.getAssignedSnapshotSplit().keySet())) {
            SnapshotSplit assignedSplit = context.getAssignedSnapshotSplit().get(splitKey);
            if (tableIds.contains(assignedSplit.getTableId())) {
                context.getAssignedSnapshotSplit().remove(splitKey);
                context.getSplitCompletedOffsets().remove(assignedSplit.splitId());
            }
        }
        boolean completed =
                context.getAssignedSnapshotSplit().isEmpty()
                        && context.getSplitCompletedOffsets().isEmpty();
        return completed;
    }

    public boolean waitingForAssignedSplits() {
        return !(splitAssigned && noMoreSplits());
    }

    /**
     * Resolves the latest stop offset with retry, so a transient failure of the underlying JDBC
     * query (e.g. a momentarily unreachable database at the snapshot-to-incremental transition)
     * does not fail the whole job. Mirrors the retry pattern used by the CDC connection factory.
     *
     * <p>Threading note: this runs on the job's own split-enumerator coordinator thread (invoked
     * via {@code IncrementalSourceEnumerator.assignSplits()} → {@code getNext()}), which is per-job
     * and not shared across concurrently running sources; the bounded backoff (at most 300ms +
     * 600ms) blocks only this job's enumerator, matching the connection-factory retry.
     */
    private Offset resolveLatestStopOffsetWithRetry(C sourceConfig) {
        final int maxRetries = 3;
        for (int attempt = 1; ; attempt++) {
            try {
                return sourceConfig.getStopConfig().getStopOffset(offsetFactory);
            } catch (RuntimeException e) {
                if (attempt < maxRetries) {
                    try {
                        Thread.sleep(300L * attempt);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new SeaTunnelException(
                                "Interrupted while retrying latest stop offset resolution", ie);
                    }
                    LOG.warn("Resolving latest stop offset failed, retry times {}", attempt, e);
                } else {
                    LOG.error("Resolving latest stop offset failed after {} attempts", attempt, e);
                    throw new SeaTunnelException(
                            "Failed to resolve the latest stop offset after "
                                    + attempt
                                    + " attempts",
                            e);
                }
            }
        }
    }
}
