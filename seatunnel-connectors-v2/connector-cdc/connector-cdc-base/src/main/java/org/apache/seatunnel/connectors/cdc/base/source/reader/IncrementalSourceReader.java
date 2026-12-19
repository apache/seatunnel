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

package org.apache.seatunnel.connectors.cdc.base.source.reader;

import org.apache.seatunnel.api.cdc.CdcProgressProvider;
import org.apache.seatunnel.api.cdc.CdcReaderProgressReport;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.MultipleRowType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotPhaseEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotSplitsAckEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotSplitsReportEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.progress.CdcProgressPositions;
import org.apache.seatunnel.connectors.cdc.base.source.progress.CdcReaderProgressTracker;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SnapshotSplitState;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SourceSplitStateBase;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordEmitter;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SingleThreadMultiplexSourceReaderBase;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SourceReaderOptions;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.fetcher.SingleThreadFetcherManager;

import io.debezium.relational.TableId;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkState;

/**
 * The multi-parallel source reader for table snapshot phase from {@link SnapshotSplit} and then
 * single-parallel source reader for table stream phase from {@link IncrementalSplit}.
 */
@Slf4j
public class IncrementalSourceReader<T, C extends SourceConfig>
        extends SingleThreadMultiplexSourceReaderBase<
                SourceRecords, T, SourceSplitBase, SourceSplitStateBase>
        implements CdcProgressProvider<CdcReaderProgressReport> {

    private final Map<String, SnapshotSplit> finishedUnackedSplits;

    private volatile boolean running = false;
    private final int subtaskId;

    private final C sourceConfig;
    private final DebeziumDeserializationSchema<T> debeziumDeserializationSchema;

    private final DataSourceDialect<C> dataSourceDialect;
    private final CdcReaderProgressTracker cdcProgressTracker;

    private transient volatile Offset snapshotChangeLogOffset;

    private final AtomicBoolean needSendSplitRequest = new AtomicBoolean(false);

    public IncrementalSourceReader(
            DataSourceDialect<C> dataSourceDialect,
            BlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue,
            Supplier<IncrementalSourceSplitReader<C>> splitReaderSupplier,
            RecordEmitter<SourceRecords, T, SourceSplitStateBase> recordEmitter,
            SourceReaderOptions options,
            SourceReader.Context context,
            C sourceConfig,
            DebeziumDeserializationSchema<T> debeziumDeserializationSchema) {
        this(
                dataSourceDialect,
                elementsQueue,
                splitReaderSupplier,
                recordEmitter,
                options,
                context,
                sourceConfig,
                debeziumDeserializationSchema,
                createLegacyProgressTracker(dataSourceDialect, recordEmitter));
    }

    public IncrementalSourceReader(
            DataSourceDialect<C> dataSourceDialect,
            BlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue,
            Supplier<IncrementalSourceSplitReader<C>> splitReaderSupplier,
            RecordEmitter<SourceRecords, T, SourceSplitStateBase> recordEmitter,
            SourceReaderOptions options,
            SourceReader.Context context,
            C sourceConfig,
            DebeziumDeserializationSchema<T> debeziumDeserializationSchema,
            CdcReaderProgressTracker cdcProgressTracker) {
        super(
                elementsQueue,
                new SingleThreadFetcherManager<>(elementsQueue, splitReaderSupplier::get),
                recordEmitter,
                options,
                context);
        this.dataSourceDialect = dataSourceDialect;
        this.sourceConfig = sourceConfig;
        // Ack events are handled on the engine's event-delivery thread while splits finish on the
        // reader thread, so the map must tolerate concurrent access.
        this.finishedUnackedSplits = new ConcurrentHashMap<>();
        this.subtaskId = context.getIndexOfSubtask();
        this.debeziumDeserializationSchema = debeziumDeserializationSchema;
        this.cdcProgressTracker = cdcProgressTracker;
    }

    private static <T> CdcReaderProgressTracker createLegacyProgressTracker(
            DataSourceDialect<?> dataSourceDialect,
            RecordEmitter<SourceRecords, T, SourceSplitStateBase> recordEmitter) {
        String connectorType = dataSourceDialect.getName();
        CdcReaderProgressTracker progressTracker =
                new CdcReaderProgressTracker(
                        connectorType == null ? CdcProgressPositions.UNKNOWN_TYPE : connectorType,
                        CdcProgressPositions.UNKNOWN_TYPE);
        if (recordEmitter instanceof IncrementalSourceRecordEmitter) {
            ((IncrementalSourceRecordEmitter<?>) recordEmitter)
                    .setCdcProgressTracker(progressTracker);
        }
        return progressTracker;
    }

    @Override
    public void pollNext(Collector<T> output) throws Exception {
        if (!running) {
            if (getNumberOfCurrentlyAssignedSplits() == 0) {
                context.sendSplitRequest();
            }
            running = true;
        }
        if (needSendSplitRequest.get()) {
            context.sendSplitRequest();
            needSendSplitRequest.compareAndSet(true, false);
        }

        if (isNoMoreSplitsAssignment() && isNoMoreElement()) {
            log.info("Reader {} send NoMoreElement event", context.getIndexOfSubtask());
            signalEndOfInput();
        } else {
            super.pollNext(output);
        }
    }

    @Override
    protected void signalEndOfInput() {
        super.signalEndOfInput();
        try {
            cdcProgressTracker.recordCompleted();
        } catch (RuntimeException failure) {
            log.debug(
                    "Unable to publish final CDC reader progress: {}",
                    failure.getClass().getName());
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        dataSourceDialect.commitChangeLogOffset(snapshotChangeLogOffset);
    }

    @Override
    public void addSplits(List<SourceSplitBase> splits) {
        // restore for finishedUnackedSplits
        List<SourceSplitBase> unfinishedSplits = new ArrayList<>();
        List<TableId> capturedTables = null;
        boolean capturedTablesDiscovered = false;
        log.info(
                "subtask {} add splits: {}",
                subtaskId,
                splits.stream().map(SourceSplitBase::splitId).collect(Collectors.joining(",")));
        for (SourceSplitBase split : splits) {
            if (split.isSnapshotSplit()) {
                SnapshotSplit snapshotSplit = split.asSnapshotSplit();
                if (snapshotSplit.isSnapshotReadFinished()) {
                    finishedUnackedSplits.put(snapshotSplit.splitId(), snapshotSplit);
                    log.info(
                            "subtask {} add finished split: {}",
                            subtaskId,
                            snapshotSplit.splitId());
                } else {
                    unfinishedSplits.add(split);
                }
            } else {
                if (sourceConfig.getStartupConfig().getStartupMode() == StartupMode.SNAPSHOT_ONLY) {
                    // Snapshot-only is a bounded startup mode that never streams binlog. A reader
                    // can only be handed an incremental split if the restored checkpoint had
                    // already entered the binlog phase (startup.mode was changed to snapshot-only
                    // across a restore). Fail fast instead of streaming binlog forever, which would
                    // break the bounded contract and leave the job running indefinitely.
                    throw new IllegalStateException(
                            String.format(
                                    "Snapshot-only startup mode received an incremental split '%s' on subtask %d. "
                                            + "Changing startup.mode across a restore is not supported.",
                                    split.splitId(), subtaskId));
                }
                IncrementalSplit incrementalSplit = split.asIncrementalSplit();
                if (hasRestoredCheckpointMetadata(incrementalSplit)) {
                    if (!capturedTablesDiscovered) {
                        capturedTables = discoverCapturedTables();
                        capturedTablesDiscovered = true;
                    }
                    incrementalSplit =
                            pruneRestoredIncrementalSplit(incrementalSplit, capturedTables);
                }
                if (incrementalSplit.getTableIds().isEmpty()) {
                    log.info(
                            "subtask {} skip restored incremental split {} because all tables have been removed from current configuration.",
                            subtaskId,
                            incrementalSplit.splitId());
                } else {
                    unfinishedSplits.add(incrementalSplit);
                }
            }
        }
        // notify split enumerator again about the finished unacked snapshot splits
        reportFinishedSnapshotSplitsIfNeed();
        // add all un-finished splits (including incremental split) to SourceReaderBase
        if (!unfinishedSplits.isEmpty()) {
            super.addSplits(unfinishedSplits);
        } else {
            // If the split received is 'isSnapshotReadFinished', we will not run this split, hence
            // we need to send the split request.
            // We cannot directly execute context.sendSplitRequest() here, as it is a synchronous
            // call and can lead to a deadlock.
            needSendSplitRequest.set(true);
        }
    }

    @Override
    protected void onSplitFinished(Map<String, SourceSplitStateBase> finishedSplitIds) {
        for (SourceSplitStateBase splitState : finishedSplitIds.values()) {
            SourceSplitBase sourceSplit = splitState.toSourceSplit();
            if (sourceSplit.isSnapshotSplit()) {
                checkState(
                        sourceSplit.asSnapshotSplit().isSnapshotReadFinished(),
                        String.format(
                                "Snapshot split should be finished, but the actual split is %s",
                                sourceSplit));
                finishedUnackedSplits.put(sourceSplit.splitId(), sourceSplit.asSnapshotSplit());
            } else {
                log.info(
                        "Incremental split {} has finished (bounded read completed).",
                        sourceSplit.splitId());
            }
        }
        reportFinishedSnapshotSplitsIfNeed();
        context.sendSplitRequest();
    }

    private void reportFinishedSnapshotSplitsIfNeed() {
        if (!finishedUnackedSplits.isEmpty()) {
            List<SnapshotSplitWatermark> completedSnapshotSplitWatermarks = new ArrayList<>();

            for (SnapshotSplit split : finishedUnackedSplits.values()) {
                completedSnapshotSplitWatermarks.add(
                        new SnapshotSplitWatermark(
                                split.splitId(),
                                split.getLowWatermark(),
                                split.getHighWatermark()));
            }
            CompletedSnapshotSplitsReportEvent reportEvent =
                    new CompletedSnapshotSplitsReportEvent();
            reportEvent.setCompletedSnapshotSplitWatermarks(completedSnapshotSplitWatermarks);
            context.sendSourceEventToEnumerator(reportEvent);
            // The splits stay in finishedUnackedSplits until the enumerator returns a
            // CompletedSnapshotSplitsAckEvent via handleSourceEvent. Clearing them eagerly
            // here would let a snapshot phase advance without the enumerator ever knowing
            // which splits the reader finished.
            log.debug(
                    "The subtask {} reports offsets of finished snapshot splits {}.",
                    subtaskId,
                    completedSnapshotSplitWatermarks);
        }
    }

    @Override
    public void handleSourceEvent(SourceEvent sourceEvent) {
        if (sourceEvent instanceof CompletedSnapshotSplitsAckEvent) {
            CompletedSnapshotSplitsAckEvent ackEvent =
                    (CompletedSnapshotSplitsAckEvent) sourceEvent;
            ackEvent.getCompletedSplits().forEach(finishedUnackedSplits::remove);
            log.debug(
                    "The subtask {} receives acknowledgements for finished snapshot splits {}.",
                    subtaskId,
                    ackEvent.getCompletedSplits());
        } else {
            super.handleSourceEvent(sourceEvent);
        }
    }

    @Override
    protected SourceSplitStateBase initializedState(SourceSplitBase split) {
        SourceSplitStateBase splitState;
        if (split.isSnapshotSplit()) {
            splitState = new SnapshotSplitState(split.asSnapshotSplit());
        } else {
            IncrementalSplit incrementalSplit = split.asIncrementalSplit();
            restoreCheckpointState(
                    incrementalSplit,
                    debeziumDeserializationSchema,
                    isSchemaChangeEnabled(sourceConfig));
            IncrementalSplitState incrementalSplitState =
                    new IncrementalSplitState(incrementalSplit);
            if (incrementalSplitState.autoEnterPureIncrementPhaseIfAllowed()) {
                log.info(
                        "The incremental split[{}] startup position {} is equal the maxSnapshotSplitsHighWatermark {}, auto enter pure increment phase.",
                        incrementalSplit.splitId(),
                        incrementalSplitState.getStartupOffset(),
                        incrementalSplitState.getMaxSnapshotSplitsHighWatermark());
                log.info("Clean the IncrementalSplit#completedSnapshotSplitInfos to empty.");
                CompletedSnapshotPhaseEvent event =
                        new CompletedSnapshotPhaseEvent(incrementalSplitState.getTableIds());
                context.sendSourceEventToEnumerator(event);
            }
            splitState = incrementalSplitState;
        }
        try {
            cdcProgressTracker.recordSplitState(splitState);
        } catch (RuntimeException failure) {
            log.debug(
                    "Unable to publish initial CDC reader progress: {}",
                    failure.getClass().getName());
        }
        return splitState;
    }

    @Override
    public CdcReaderProgressReport getCdcProgress() {
        return cdcProgressTracker.current();
    }

    /**
     * Restores the deserializer's runtime schema and Debezium table history from a checkpointed
     * incremental split.
     *
     * <p>The checkpointed runtime schema is only restored when {@code schemaChangeEnabled} is true.
     * Restoring it replaces the schema discovered from the live database at startup, so any column
     * added while the job was stopped disappears from the produced rows until the change stream
     * widens the schema again; only a job that propagates schema changes (MySQL DDL events,
     * PostgreSQL RELATION messages, all gated on {@code schema-changes.enabled}) can do that. A job
     * with schema change propagation disabled would otherwise keep silently dropping such columns
     * after every savepoint restore, so it keeps the live-discovered schema, which is the contract
     * it always had. Debezium table history is restored in both cases: it only drives how the
     * change stream itself is decoded and is never widened by SeaTunnel.
     *
     * @param incrementalSplit the split restored from checkpoint state
     * @param debeziumDeserializationSchema the deserializer whose runtime state is restored
     * @param schemaChangeEnabled whether this job propagates source schema changes downstream
     */
    static <T> void restoreCheckpointState(
            IncrementalSplit incrementalSplit,
            DebeziumDeserializationSchema<T> debeziumDeserializationSchema,
            boolean schemaChangeEnabled) {
        List<CatalogTable> checkpointTables = incrementalSplit.getCheckpointTables();
        if (!schemaChangeEnabled) {
            if ((checkpointTables != null && !checkpointTables.isEmpty())
                    || incrementalSplit.getCheckpointDataType() != null) {
                log.info(
                        "The incremental split[{}] carries a checkpoint schema, but schema change propagation is disabled for this job, so the live discovered schema is kept instead of restoring the checkpoint schema.",
                        incrementalSplit.splitId());
            }
        } else if (checkpointTables != null && !checkpointTables.isEmpty()) {
            log.info(
                    "The incremental split[{}] has {} checkpoint table(s) for restore: {}.",
                    incrementalSplit.splitId(),
                    checkpointTables.size(),
                    toCheckpointTablePaths(checkpointTables));
            debeziumDeserializationSchema.restoreCheckpointProducedType(checkpointTables);
        } else if (incrementalSplit.getCheckpointDataType() != null) {
            // Keep reading checkpoints written before checkpoint tables were introduced.
            List<CatalogTable> legacyCheckpointTables =
                    restoreLegacyCheckpointTables(incrementalSplit);
            if (legacyCheckpointTables.isEmpty()) {
                log.warn(
                        "Skip restoring the legacy checkpoint data type for incremental split[{}] because the table identity cannot be recovered from split state.",
                        incrementalSplit.splitId());
            } else {
                log.info(
                        "The incremental split[{}] restores {} legacy checkpoint table(s): {}.",
                        incrementalSplit.splitId(),
                        legacyCheckpointTables.size(),
                        toCheckpointTablePaths(legacyCheckpointTables));
                debeziumDeserializationSchema.restoreCheckpointProducedType(legacyCheckpointTables);
            }
        }

        Map<TableId, byte[]> historyTableChanges = incrementalSplit.getHistoryTableChanges();
        if (historyTableChanges != null && !historyTableChanges.isEmpty()) {
            log.info(
                    "The incremental split[{}] has checkpoint history table changes for restore.",
                    incrementalSplit.splitId());
            debeziumDeserializationSchema.restoreCheckpointHistoryTableChanges(historyTableChanges);
        }
    }

    /**
     * Resolves whether the job propagates source schema changes downstream, i.e. the value of
     * {@code schema-changes.enabled} as every JDBC-based CDC connector forwards it to Debezium's
     * {@code include.schema.changes}. This is the same switch that gates DDL emission in the MySQL
     * connector and the RELATION listener in the PostgreSQL connector, so it tells exactly whether
     * a checkpoint-restored runtime schema can ever be widened again by the change stream. Non-JDBC
     * sources never emit schema change events and therefore report false.
     *
     * @param sourceConfig the reader's source configuration
     * @return true when schema change propagation is enabled for this job
     */
    static boolean isSchemaChangeEnabled(SourceConfig sourceConfig) {
        if (sourceConfig instanceof JdbcSourceConfig) {
            return ((JdbcSourceConfig) sourceConfig)
                    .getDbzConnectorConfig()
                    .isSchemaChangesHistoryEnabled();
        }
        return false;
    }

    /**
     * Reconstructs catalog tables from legacy row types without inventing table identities. A
     * single-table row type is usable only when the split identifies exactly one table.
     */
    private static List<CatalogTable> restoreLegacyCheckpointTables(
            IncrementalSplit incrementalSplit) {
        if (incrementalSplit.getCheckpointDataType() instanceof MultipleRowType) {
            MultipleRowType checkpointTables =
                    (MultipleRowType) incrementalSplit.getCheckpointDataType();
            return Arrays.stream(checkpointTables.getTableIds())
                    .map(
                            tableId ->
                                    toLegacyCheckpointTable(
                                            tableId, checkpointTables.getRowType(tableId)))
                    .collect(Collectors.toList());
        }

        List<TableId> tableIds = incrementalSplit.getTableIds();
        if (tableIds == null || tableIds.size() != 1) {
            return Collections.emptyList();
        }

        return Collections.singletonList(
                CatalogTableUtil.getCatalogTable(
                        "schema",
                        tableIds.get(0).catalog(),
                        tableIds.get(0).schema(),
                        tableIds.get(0).table(),
                        (SeaTunnelRowType) incrementalSplit.getCheckpointDataType()));
    }

    /** Preserves the original table path when converting a legacy checkpoint row type. */
    private static CatalogTable toLegacyCheckpointTable(
            String tableId, org.apache.seatunnel.api.table.type.SeaTunnelRowType rowType) {
        TablePath tablePath = TablePath.of(tableId);
        // The deprecated getCatalogTable(String, RowType) overload treats the full table path as a
        // plain tableName and injects a synthetic "default" prefix. Build the identifier
        // explicitly so restored legacy checkpoint tables keep their original path.
        return CatalogTableUtil.getCatalogTable(
                "schema",
                tablePath.getDatabaseName(),
                tablePath.getSchemaName(),
                tablePath.getTableName(),
                rowType);
    }

    /**
     * Returns table identities for restore logging without including checkpoint schema payloads.
     */
    private static List<String> toCheckpointTablePaths(List<CatalogTable> checkpointTables) {
        return checkpointTables.stream()
                .map(table -> table.getTablePath().getFullName())
                .collect(Collectors.toList());
    }

    private List<TableId> discoverCapturedTables() {
        try {
            return dataSourceDialect.discoverDataCollections(sourceConfig);
        } catch (Exception e) {
            log.warn(
                    "Failed to discover captured tables while restoring CDC split. "
                            + "Keeping restored checkpoint state unchanged.",
                    e);
            return null;
        }
    }

    private IncrementalSplit pruneRestoredIncrementalSplit(
            IncrementalSplit incrementalSplit, List<TableId> capturedTables) {
        if (capturedTables == null) {
            return incrementalSplit;
        }
        if (capturedTables.isEmpty() && !incrementalSplit.getTableIds().isEmpty()) {
            log.warn(
                    "Skip pruning restored incremental split {} because captured table discovery returned "
                            + "an empty result. Keeping restored checkpoint state unchanged.",
                    incrementalSplit.splitId());
            return incrementalSplit;
        }
        IncrementalSplit prunedSplit =
                incrementalSplit.pruneTables(capturedTables, dataSourceDialect::toTableId);
        if (prunedSplit.getTableIds().size() != incrementalSplit.getTableIds().size()) {
            log.info(
                    "Pruned restored incremental split {} tables from {} to {} based on current captured tables.",
                    incrementalSplit.splitId(),
                    incrementalSplit.getTableIds(),
                    prunedSplit.getTableIds());
        }
        return prunedSplit;
    }

    private boolean hasRestoredCheckpointMetadata(IncrementalSplit incrementalSplit) {
        return incrementalSplit.getCheckpointDataType() != null
                || (incrementalSplit.getCheckpointTables() != null
                        && !incrementalSplit.getCheckpointTables().isEmpty())
                || (incrementalSplit.getHistoryTableChanges() != null
                        && !incrementalSplit.getHistoryTableChanges().isEmpty());
    }

    @Override
    public List<SourceSplitBase> snapshotState(long checkpointId) {
        List<SourceSplitBase> stateSplits = super.snapshotState(checkpointId);

        // unfinished splits
        List<SourceSplitBase> unfinishedSplits =
                stateSplits.stream()
                        .filter(split -> !finishedUnackedSplits.containsKey(split.splitId()))
                        .collect(Collectors.toList());

        // add finished snapshot splits that didn't receive ack yet
        unfinishedSplits.addAll(finishedUnackedSplits.values());

        if (isIncrementalSplitPhase(unfinishedSplits)) {
            IncrementalSplit incrementalSplit = unfinishedSplits.get(0).asIncrementalSplit();
            snapshotChangeLogOffset = incrementalSplit.getStartupOffset();
            return snapshotCheckpointDataType(incrementalSplit);
        }

        return unfinishedSplits;
    }

    @Override
    protected SourceSplitBase toSplitType(String splitId, SourceSplitStateBase splitState) {
        return splitState.toSourceSplit();
    }

    private boolean isIncrementalSplitPhase(List<SourceSplitBase> stateSplits) {
        return stateSplits.size() == 1 && stateSplits.get(0).isIncrementalSplit();
    }

    private List<SourceSplitBase> snapshotCheckpointDataType(IncrementalSplit incrementalSplit) {
        // Snapshot current table struct to checkpoint
        List<CatalogTable> checkpointTables = debeziumDeserializationSchema.getProducedType();

        // Snapshot current history table changes to checkpoint for debezium
        IncrementalSplit newIncrementalSplit =
                new IncrementalSplit(
                        incrementalSplit,
                        checkpointTables,
                        debeziumDeserializationSchema.getHistoryTableChanges());
        log.debug(
                "Snapshot checkpoint datatype {} into split[{}] state.",
                checkpointTables,
                incrementalSplit.splitId());
        return Arrays.asList(newIncrementalSplit);
    }
}
