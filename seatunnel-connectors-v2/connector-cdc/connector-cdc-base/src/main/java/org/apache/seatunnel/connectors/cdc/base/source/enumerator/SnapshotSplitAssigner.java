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

import org.apache.seatunnel.api.source.MetricValue;
import org.apache.seatunnel.api.source.SourceEnumeratorMetrics;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.splitter.ChunkSplitter;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.SnapshotPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.progress.CdcEnumeratorProgressSource;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.relational.TableId;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkArgument;

/** Assigner for snapshot split. */
public class SnapshotSplitAssigner<C extends SourceConfig>
        implements SplitAssigner, CdcEnumeratorProgressSource {
    private static final Logger LOG = LoggerFactory.getLogger(SnapshotSplitAssigner.class);

    private final SplitAssigner.Context<C> context;

    private final C sourceConfig;
    private final List<TableId> alreadyProcessedTables;
    private final Queue<SnapshotSplit> remainingSplits;
    private final Map<String, SnapshotSplit> assignedSplits;
    private final Map<String, SnapshotSplitWatermark> splitCompletedOffsets;
    private final java.util.Set<String> activeSplits;
    private volatile boolean assignerCompleted;
    private final int currentParallelism;
    private final Deque<TableId> remainingTables;
    private final boolean isRemainingTablesCheckpointed;

    private ChunkSplitter chunkSplitter;
    private boolean isTableIdCaseSensitive;

    private Long checkpointIdToFinish;
    private final DataSourceDialect<C> dialect;

    // Mutations use this assigner's monitor, but discovery/chunking and progress reads never do.
    private boolean discoveringTables;
    private boolean chunkingTable;
    private volatile SourceEnumeratorMetrics latestProgress;

    SnapshotSplitAssigner(
            SplitAssigner.Context<C> context,
            int currentParallelism,
            List<TableId> remainingTables,
            boolean isTableIdCaseSensitive,
            DataSourceDialect<C> dialect) {
        this(
                context,
                currentParallelism,
                new ArrayList<>(),
                new ArrayList<>(),
                new HashMap<>(),
                new HashMap<>(),
                false,
                remainingTables,
                isTableIdCaseSensitive,
                true,
                dialect);
    }

    SnapshotSplitAssigner(
            SplitAssigner.Context<C> context,
            int currentParallelism,
            SnapshotPhaseState checkpoint,
            DataSourceDialect<C> dialect) {
        this(
                context,
                currentParallelism,
                checkpoint.getAlreadyProcessedTables(),
                checkpoint.getRemainingSplits(),
                checkpoint.getAssignedSplits(),
                checkpoint.getSplitCompletedOffsets(),
                checkpoint.isAssignerCompleted(),
                checkpoint.getRemainingTables(),
                checkpoint.isTableIdCaseSensitive(),
                checkpoint.isRemainingTablesCheckpointed(),
                dialect);
    }

    private SnapshotSplitAssigner(
            SplitAssigner.Context<C> context,
            int currentParallelism,
            List<TableId> alreadyProcessedTables,
            List<SnapshotSplit> remainingSplits,
            Map<String, SnapshotSplit> assignedSplits,
            Map<String, SnapshotSplitWatermark> splitCompletedOffsets,
            boolean assignerCompleted,
            List<TableId> remainingTables,
            boolean isTableIdCaseSensitive,
            boolean isRemainingTablesCheckpointed,
            DataSourceDialect<C> dialect) {
        this.context = context;
        this.sourceConfig = context.getSourceConfig();
        this.currentParallelism = currentParallelism;
        this.alreadyProcessedTables = Collections.synchronizedList(alreadyProcessedTables);
        this.remainingSplits = new ArrayDeque<>(remainingSplits);
        this.assignedSplits = new ConcurrentHashMap<>(assignedSplits);
        this.splitCompletedOffsets = new ConcurrentHashMap<>(splitCompletedOffsets);
        this.activeSplits = new java.util.HashSet<>(assignedSplits.keySet());
        this.splitCompletedOffsets.keySet().forEach(this.activeSplits::remove);
        this.assignerCompleted = assignerCompleted;
        this.remainingTables = new ArrayDeque<>(remainingTables);
        this.isRemainingTablesCheckpointed = isRemainingTablesCheckpointed;
        this.isTableIdCaseSensitive = isTableIdCaseSensitive;
        this.dialect = dialect;
        this.discoveringTables = !isRemainingTablesCheckpointed && !assignerCompleted;
        publishProgress();

        LOG.info("SnapshotSplitAssigner created with remaining tables: {}", this.remainingTables);
        LOG.info(
                "SnapshotSplitAssigner created with remaining splits: [{}]",
                this.remainingSplits.stream()
                        .map(SnapshotSplit::splitId)
                        .collect(Collectors.joining(",")));
        LOG.info(
                "SnapshotSplitAssigner created with assigned splits: {}",
                this.assignedSplits.keySet());
    }

    @Override
    public void open() {
        ChunkSplitter openedSplitter = dialect.createChunkSplitter(sourceConfig);

        // the legacy state didn't snapshot remaining tables, discovery remaining table here
        if (!isRemainingTablesCheckpointed && !assignerCompleted) {
            try {
                final List<TableId> discoverTables = dialect.discoverDataCollections(sourceConfig);
                context.getCapturedTables().addAll(discoverTables);
                discoverTables.removeAll(alreadyProcessedTables);
                boolean caseSensitive = dialect.isDataCollectionIdCaseSensitive(sourceConfig);
                synchronized (this) {
                    this.remainingTables.addAll(discoverTables);
                    this.isTableIdCaseSensitive = caseSensitive;
                    this.discoveringTables = false;
                    publishProgress();
                }
            } catch (Exception e) {
                throw new RuntimeException("Failed to discover remaining tables to capture", e);
            }
        }
        synchronized (this) {
            chunkSplitter = openedSplitter;
        }
    }

    @Override
    public Optional<SourceSplitBase> getNext() {
        while (true) {
            final TableId nextTable;
            final ChunkSplitter splitter;
            synchronized (this) {
                if (chunkSplitter == null) {
                    return Optional.empty();
                }
                SnapshotSplit split = remainingSplits.poll();
                if (split != null) {
                    assignedSplits.put(split.splitId(), split);
                    if (!splitCompletedOffsets.containsKey(split.splitId())) {
                        activeSplits.add(split.splitId());
                    }
                    context.getAssignedSnapshotSplit().put(split.splitId(), split);
                    publishProgress();
                    return Optional.of(split);
                }
                if (chunkingTable || remainingTables.isEmpty()) {
                    return Optional.empty();
                }
                // Keep the table checkpointable while its split plan is being built.
                nextTable = remainingTables.getFirst();
                splitter = chunkSplitter;
                chunkingTable = true;
                publishProgress();
            }
            final Collection<SnapshotSplit> splits;
            try {
                splits = splitter.generateSplits(nextTable);
            } catch (RuntimeException | Error failure) {
                synchronized (this) {
                    chunkingTable = false;
                    publishProgress();
                }
                throw failure;
            }
            synchronized (this) {
                remainingSplits.addAll(splits);
                remainingTables.removeFirst();
                alreadyProcessedTables.add(nextTable);
                chunkingTable = false;
                publishProgress();
            }
        }
    }

    @Override
    public synchronized boolean waitingForCompletedSplits() {
        return !allSplitsCompleted();
    }

    @Override
    public synchronized void onCompletedSplits(
            List<SnapshotSplitWatermark> completedSplitWatermarks) {
        completedSplitWatermarks.forEach(
                watermark -> {
                    String splitId = watermark.getSplitId();
                    this.splitCompletedOffsets.put(splitId, watermark);
                    this.activeSplits.remove(watermark.getSplitId());
                });
        if (allSplitsCompleted()) {
            if (currentParallelism == 1) {
                // A single-reader job completes immediately. Zeta disables checkpointing
                // entirely for batch jobs without 'checkpoint.interval', so waiting for
                // notifyCheckpointComplete would hang such a job forever. The failover risk
                // of skipping the checkpoint wait is covered by the durable finished-unacked
                // splits in the reader's own checkpoint, whose re-report on restore and the
                // back-fill in restoreCompletedSnapshotSplit reconstruct the completion state
                // without replaying the splits.
                assignerCompleted = true;
                LOG.info(
                        "Snapshot split assigner received all splits completed at parallelism 1, snapshot split assigner is turn into completed status.");
            } else {
                // Multi-reader jobs must wait for a complete checkpoint before switching to
                // the incremental phase, so that all records of snapshot splits are completely
                // processed in the pipeline and no incremental record can overtake a snapshot
                // record of the same key.
                LOG.info(
                        "Snapshot split assigner received all splits completed at parallelism {}, waiting for a complete checkpoint to mark the assigner completed.",
                        currentParallelism);
            }
        }
        publishProgress();
    }

    @Override
    public synchronized void addSplits(Collection<SourceSplitBase> splits) {
        for (SourceSplitBase split : splits) {
            SnapshotSplit snapshotSplit = split.asSnapshotSplit();
            if (restoreCompletedSnapshotSplit(snapshotSplit)) {
                LOG.info(
                        "Restore completed snapshot split {} from checkpoint without replaying it",
                        snapshotSplit.splitId());
                continue;
            }
            remainingSplits.add(snapshotSplit);
            // we should remove the add-backed splits from the assigned list, because they are
            // failed
            assignedSplits.remove(snapshotSplit.splitId());
            splitCompletedOffsets.remove(snapshotSplit.splitId());
            activeSplits.remove(snapshotSplit.splitId());
        }
        publishProgress();
    }

    @Override
    public synchronized SnapshotPhaseState snapshotState(long checkpointId) {
        // Engine serialization holds enumeratorContext, but add-back uses task/assigner monitors.
        // Detach collections so later add-back cannot mutate the state being serialized.
        SnapshotPhaseState state =
                new SnapshotPhaseState(
                        new ArrayList<>(alreadyProcessedTables),
                        remainingSplits.isEmpty()
                                ? new ArrayList<>()
                                : new ArrayList<>(remainingSplits),
                        new HashMap<>(assignedSplits),
                        new HashMap<>(splitCompletedOffsets),
                        assignerCompleted,
                        remainingTables.isEmpty()
                                ? new ArrayList<>()
                                : new ArrayList<>(remainingTables),
                        isTableIdCaseSensitive,
                        true);
        // we need a complete checkpoint before mark this assigner to be completed, to wait for all
        // records of snapshot splits are completely processed
        if (checkpointIdToFinish == null && !assignerCompleted && allSplitsCompleted()) {
            checkpointIdToFinish = checkpointId;
        }
        return state;
    }

    @Override
    public synchronized void notifyCheckpointComplete(long checkpointId) {
        // we have waited for at-least one complete checkpoint after all snapshot-splits are
        // completed, then we can mark snapshot assigner as completed.
        if (checkpointIdToFinish != null && !assignerCompleted && allSplitsCompleted()) {
            assignerCompleted = checkpointId >= checkpointIdToFinish;
            LOG.info("Snapshot split assigner is turn into completed status.");
        }
    }

    /** Indicates there is no more splits available in this assigner. */
    public synchronized boolean noMoreSplits() {
        return remainingTables.isEmpty() && remainingSplits.isEmpty();
    }

    /**
     * Returns whether the snapshot split assigner is completed, which indicates there is no more
     * splits and all records of splits have been completely processed in the pipeline.
     */
    public boolean isCompleted() {
        return assignerCompleted;
    }

    @Override
    public SourceEnumeratorMetrics getCdcEnumeratorProgress() {
        return latestProgress;
    }

    private void publishProgress() {
        int assigned = assignedSplits.size();
        int completed = splitCompletedOffsets.size();
        int inFlight = activeSplits.size();
        boolean exact = (long) assigned == (long) completed + inFlight;
        latestProgress =
                new SourceEnumeratorMetrics(
                        snapshotAssignmentStatus(),
                        MetricValue.exact(remainingSplits.size()),
                        exact ? MetricValue.exact(assigned) : MetricValue.bestEffort(assigned),
                        exact ? MetricValue.exact(inFlight) : MetricValue.bestEffort(inFlight),
                        exact ? MetricValue.exact(completed) : MetricValue.bestEffort(completed),
                        MetricValue.exact(remainingTables.size()),
                        Collections.emptyMap());
    }

    private String snapshotAssignmentStatus() {
        if (discoveringTables || chunkingTable || !remainingTables.isEmpty()) {
            return "DISCOVERING";
        }
        if (!remainingSplits.isEmpty()) {
            return "ASSIGNING";
        }
        return "COMPLETED";
    }

    // -------------------------------------------------------------------------------------------

    /**
     * Returns whether all splits are completed which means no more splits and all assigned splits
     * are completed.
     */
    private boolean allSplitsCompleted() {
        return noMoreSplits() && assignedSplits.size() == splitCompletedOffsets.size();
    }

    /**
     * Returns whether the restored split already has durable completion state in the checkpoint,
     * and back-fills any missing completion watermark from the split itself.
     *
     * <p>A finished reader that never reported its watermark before failover (for example because
     * the reader crashed immediately after marking the split as snapshot-read-finished but before
     * its next CompletedSnapshotSplitsReportEvent went out) can show up after restore as a finished
     * split whose watermark has not yet been checkpointed. Without back-fill, the enumerator would
     * re-enqueue the split and the snapshot phase would never finish.
     *
     * <p>The split is skipped on add-back in that case, and the missing watermark is reconstructed
     * from the split's own low/high watermark. If the split was not finished before the failover we
     * still re-enqueue it so the reader can replay it from its persisted state.
     */
    private boolean restoreCompletedSnapshotSplit(SnapshotSplit snapshotSplit) {
        if (!snapshotSplit.isSnapshotReadFinished()
                || !assignedSplits.containsKey(snapshotSplit.splitId())) {
            return false;
        }
        splitCompletedOffsets.putIfAbsent(
                snapshotSplit.splitId(),
                new SnapshotSplitWatermark(
                        snapshotSplit.splitId(),
                        snapshotSplit.getLowWatermark(),
                        snapshotSplit.getHighWatermark()));
        activeSplits.remove(snapshotSplit.splitId());
        return true;
    }

    @VisibleForTesting
    Map<String, SnapshotSplit> getAssignedSplits() {
        return assignedSplits;
    }

    @VisibleForTesting
    Map<String, SnapshotSplitWatermark> getSplitCompletedOffsets() {
        return splitCompletedOffsets;
    }

    public synchronized boolean completedSnapshotPhase(List<TableId> tableIds) {
        checkArgument(isCompleted() && allSplitsCompleted());

        for (String splitKey : new ArrayList<>(assignedSplits.keySet())) {
            SnapshotSplit assignedSplit = assignedSplits.get(splitKey);
            if (tableIds.contains(assignedSplit.getTableId())) {
                assignedSplits.remove(splitKey);
                splitCompletedOffsets.remove(assignedSplit.splitId());
                activeSplits.remove(assignedSplit.splitId());
            }
        }

        publishProgress();
        return assignedSplits.isEmpty() && splitCompletedOffsets.isEmpty();
    }
}
