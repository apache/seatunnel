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

    public IncrementalSplitAssigner(
            SplitAssigner.Context<C> context,
            int incrementalParallelism,
            OffsetFactory offsetFactory) {
        this.context = context;
        this.incrementalParallelism = incrementalParallelism;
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
        this.incrementalParallelism = incrementalParallelism;
        this.offsetFactory = offsetFactory;
        this.restoredFromCheckpoint = true;
        this.startupOffset = checkpointState == null ? null : checkpointState.getStartupOffset();
        this.resolvedStopOffset = checkpointState == null ? null : checkpointState.getStopOffset();
        this.splitAssigned = checkpointState != null && checkpointState.isSplitAssigned();
        if (checkpointState != null) {
            for (IncrementalSplit split : checkpointState.getRemainingSplits()) {
                IncrementalSplit retainedSplit = pruneSplitTables(split, Collections.emptySet());
                if (retainedSplit == null) {
                    continue;
                }
                // Queued splits bypass addSplits and go straight to a reader after restore.
                List<CompletedSnapshotSplitInfo> infos =
                        retainedSplit.getCompletedSnapshotSplitInfos();
                if (infos != null) {
                    for (CompletedSnapshotSplitInfo info : infos) {
                        validateRestoredWatermark(retainedSplit.splitId(), info);
                    }
                }
                remainingSplits.add(retainedSplit);
            }
            if (checkpointState.isAssignedTablesCheckpointed()) {
                checkpointState.getAssignedTables().stream()
                        .filter(context.getCapturedTables()::contains)
                        .forEach(assignedTables::add);
            } else if (splitAssigned) {
                assignedTables.addAll(context.getCapturedTables());
            }
            this.nextSplitIndex = resolveRestoredNextSplitIndex(checkpointState);
        }
    }

    @Override
    public void open() {}

    @Override
    public Optional<SourceSplitBase> getNext() {
        if (splitAssigned) {
            Set<TableId> tablesToCreate = getPendingTablesToAssign();
            if (!tablesToCreate.isEmpty()) {
                int[] nextIndexRef = new int[] {nextSplitIndex};
                List<IncrementalSplit> createdSplits =
                        createIncrementalSplitsForTables(
                                tablesToCreate,
                                startWithSnapshotMinimumOffset,
                                collectUsedSplitIds(remainingSplits),
                                nextIndexRef);
                nextSplitIndex = nextIndexRef[0];
                pendingReturnedTables.clear();
                assignedTables.addAll(tablesToCreate);
                remainingSplits.addAll(createdSplits);
            }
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
        pendingReturnedTables.clear();
        List<IncrementalSplit> incrementalSplits =
                createIncrementalSplits(startWithSnapshotMinimumOffset);
        incrementalSplits.forEach(split -> assignedTables.addAll(split.getTableIds()));
        remainingSplits.addAll(incrementalSplits);
        splitAssigned = true;
        return getNext();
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
        assignedSplits.values().forEach(split -> split.getTableIds().forEach(allTables::remove));
        remainingSplits.forEach(split -> split.getTableIds().forEach(allTables::remove));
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
                            for (CompletedSnapshotSplitInfo info : completedSnapshotSplitInfos) {
                                if (!context.getCapturedTables().contains(info.getTableId())) {
                                    continue;
                                }
                                validateRestoredWatermark(incrementalSplit.splitId(), info);
                                context.getSplitCompletedOffsets()
                                        .put(info.getSplitId(), info.getWatermark());
                                context.getAssignedSnapshotSplit()
                                        .put(info.getSplitId(), info.asSnapshotSplit());
                            }
                            for (TableId tableId : incrementalSplit.getTableIds()) {
                                if (!context.getCapturedTables().contains(tableId)) {
                                    continue;
                                }
                                returnedTables.add(tableId);
                                pendingReturnedTables.add(tableId);
                                tableWatermarks.put(tableId, startupOffset);
                                tableStartupOffsets.put(
                                        tableId,
                                        laterOf(
                                                startupOffset,
                                                incrementalSplit
                                                        .getTableStartupOffsets()
                                                        .get(tableId)));
                            }
                            if (this.startupOffset == null) {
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
                                    && context.getSourceConfig() != null
                                    && context.getSourceConfig().getStopConfig().getStopMode()
                                            == StopMode.LATEST
                                    && incrementalSplit.getStopOffset() != null) {
                                resolvedStopOffset = incrementalSplit.getStopOffset();
                            }
                            checkpointTables = incrementalSplit.getCheckpointTables();
                            historyTableChanges = incrementalSplit.getHistoryTableChanges();
                        });
        if (!returnedTables.isEmpty()) {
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
        if (splitAssigned && !pendingReturnedTables.isEmpty()) {
            checkpointRemainingSplits.addAll(
                    createIncrementalSplitsForTables(
                            new LinkedHashSet<>(pendingReturnedTables),
                            startWithSnapshotMinimumOffset,
                            collectUsedSplitIds(checkpointRemainingSplits),
                            snapshotNextIndex));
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
        int[] nextIndexRef = new int[] {nextSplitIndex};
        List<IncrementalSplit> splits =
                createIncrementalSplitsForTables(
                        getRemainingTables(),
                        startWithSnapshotMinimumOffset,
                        collectUsedSplitIds(remainingSplits),
                        nextIndexRef);
        nextSplitIndex = nextIndexRef[0];
        return splits;
    }

    private List<IncrementalSplit> createIncrementalSplitsForTables(
            Set<TableId> tables,
            boolean startWithSnapshotMinimumOffset,
            Set<String> usedSplitIds,
            int[] nextIndexRef) {
        List<TableId>[] capturedTables = new List[incrementalParallelism];
        int i = 0;
        for (TableId tableId : tables) {
            int index = i % incrementalParallelism;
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
            incrementalSplits.add(
                    createIncrementalSplit(
                            capturedTable, splitIndex, startWithSnapshotMinimumOffset));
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
        return new IncrementalSplit(
                split.splitId(),
                keptTables,
                split.getStartupOffset(),
                split.getStopOffset(),
                keptCompletedSnapshotSplitInfos,
                split.getCheckpointTables(),
                keptHistoryTableChanges,
                keptTableStartupOffsets);
    }

    private IncrementalSplit createIncrementalSplit(
            List<TableId> capturedTables, int index, boolean startWithSnapshotMinimumOffset) {
        C sourceConfig = context.getSourceConfig();
        final List<SnapshotSplit> assignedSnapshotSplit =
                context.getAssignedSnapshotSplit().values().stream()
                        .filter(split -> capturedTables.contains(split.getTableId()))
                        .sorted(Comparator.comparing(SourceSplitBase::splitId))
                        .collect(Collectors.toList());

        Map<String, SnapshotSplitWatermark> splitCompletedOffsets =
                context.getSplitCompletedOffsets();
        final List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos = new ArrayList<>();
        Offset minOffset = null;
        for (SnapshotSplit split : assignedSnapshotSplit) {
            SnapshotSplitWatermark splitWatermark = splitCompletedOffsets.get(split.splitId());
            if (splitWatermark == null) {
                throw incompleteCheckpointState(
                        "Cannot create incremental split for table '%s': missing completed snapshot watermark for assigned split '%s'.",
                        split.getTableId(), split.splitId());
            }
            if (splitWatermark.getHighWatermark() == null) {
                throw incompleteCheckpointState(
                        "Cannot create incremental split for table '%s': completed snapshot split '%s' has null high watermark.",
                        split.getTableId(), split.splitId());
            }
            if (startWithSnapshotMinimumOffset
                    || !tableWatermarks.containsKey(split.getTableId())) {
                Offset splitOffset =
                        sourceConfig.isExactlyOnce()
                                ? splitWatermark.getHighWatermark()
                                : splitWatermark.getLowWatermark();
                if (splitOffset == null) {
                    throw incompleteCheckpointState(
                            "Cannot create incremental split for table '%s': completed snapshot split '%s' has null low watermark (exactly_once=false).",
                            split.getTableId(), split.splitId());
                }
                if (minOffset == null || splitOffset.isBefore(minOffset)) {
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
        for (TableId tableId : capturedTables) {
            Offset watermark = tableWatermarks.get(tableId);
            if (watermark != null && (minOffset == null || watermark.isBefore(minOffset))) {
                minOffset = watermark;
                LOG.debug(
                        "Find the min offset {} of change log in table-watermarks {}",
                        watermark,
                        tableId);
            }
        }
        if (minOffset == null && startupOffset == null) {
            if (restoredFromCheckpoint
                    && sourceConfig.getStartupConfig().getStartupMode()
                            == StartupMode.COMMITTED_OFFSET) {
                throw new IllegalStateException(
                        "The restored committed-offset checkpoint does not contain its startup offset");
            }
            startupOffset = sourceConfig.getStartupConfig().getStartupOffset(offsetFactory);
        }
        Offset incrementalSplitStartOffset = minOffset != null ? minOffset : startupOffset;
        // Restored tables from different splits can be regrouped into this split, which starts at
        // the earliest of their offsets. Keep the offset of every table that was already read
        // further, so the reader does not emit those records a second time.
        Map<TableId, Offset> splitTableStartupOffsets = new HashMap<>();
        for (TableId tableId : capturedTables) {
            Offset tableStartupOffset = tableStartupOffsets.get(tableId);
            if (tableStartupOffset != null
                    && incrementalSplitStartOffset != null
                    && tableStartupOffset.isAfter(incrementalSplitStartOffset)) {
                splitTableStartupOffsets.put(tableId, tableStartupOffset);
            }
        }
        // stop.mode=latest: resolve the stop offset exactly once here, at the first
        // incremental split creation, and reuse the same value for every subsequent split
        // and for the checkpoint. This is the single authoritative resolution point (the
        // split handed to the reader and the checkpointed value can never diverge, so a
        // restore cannot silently move the stop boundary). Other stop modes keep the
        // split's configured offset from StopConfig.
        if (resolvedStopOffset == null
                && sourceConfig.getStopConfig().getStopMode() == StopMode.LATEST) {
            // The latest() resolution opens a fresh JDBC connection to query the current
            // binlog position; a transient failure at this exact snapshot-to-incremental
            // transition point must not fail the whole job, so retry with a short backoff
            // (mirrors the connection-factory retry pattern).
            resolvedStopOffset = resolveLatestStopOffsetWithRetry(sourceConfig);
            LOG.info(
                    "stop.mode=latest: resolved stop offset {} at incremental split creation",
                    resolvedStopOffset);
        }
        Offset incrementalSplitStopOffset =
                resolvedStopOffset != null
                        ? resolvedStopOffset
                        : sourceConfig.getStopConfig().getStopOffset(offsetFactory);
        return new IncrementalSplit(
                String.format(INCREMENTAL_SPLIT_ID, index),
                capturedTables,
                incrementalSplitStartOffset,
                incrementalSplitStopOffset,
                completedSnapshotSplitInfos,
                checkpointTables,
                historyTableChanges,
                splitTableStartupOffsets);
    }

    private static Offset laterOf(Offset offset, Offset other) {
        if (offset == null) {
            return other;
        }
        return other != null && other.isAfter(offset) ? other : offset;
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

    private static void validateRestoredWatermark(
            String incrementalSplitId, CompletedSnapshotSplitInfo info) {
        SnapshotSplitWatermark watermark = info.getWatermark();
        if (watermark == null || watermark.getHighWatermark() == null) {
            throw incompleteCheckpointState(
                    "Cannot restore incremental split '%s': completed snapshot split '%s' for table '%s' %s.",
                    incrementalSplitId,
                    info.getSplitId(),
                    info.getTableId(),
                    watermark == null ? "is missing its watermark" : "has null high watermark");
        }
    }

    private static IllegalStateException incompleteCheckpointState(String detail, Object... args) {
        return new IllegalStateException(
                String.format(detail, args)
                        + " The restored checkpoint state is incomplete; submit a new job or restore from another complete checkpoint.");
    }
}
