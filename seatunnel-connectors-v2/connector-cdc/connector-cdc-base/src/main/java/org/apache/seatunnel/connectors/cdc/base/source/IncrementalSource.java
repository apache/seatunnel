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

package org.apache.seatunnel.connectors.cdc.base.source;

import org.apache.seatunnel.shade.com.google.common.collect.Sets;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.SupportCoordinate;
import org.apache.seatunnel.api.source.SupportSchemaChangeBehavior;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.MetadataColumn;
import org.apache.seatunnel.api.table.catalog.MetadataSchema;
import org.apache.seatunnel.api.table.schema.SchemaChangeBehavior;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.CommonOptions;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StopConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.JdbcSourceOptions;
import org.apache.seatunnel.connectors.cdc.base.option.SourceOptions;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.schema.SchemaChangeResolver;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.HybridSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.IncrementalSourceEnumerator;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.IncrementalSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.MixedSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.SnapshotOnlySplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.SplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.HybridPendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.MixedPendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.PendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.SnapshotPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceReader;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceRecordEmitter;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceSplitReader;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SourceSplitStateBase;
import org.apache.seatunnel.connectors.cdc.base.utils.CatalogTableUtils;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.cdc.debezium.DeserializeFormat;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordEmitter;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SourceReaderOptions;
import org.apache.seatunnel.format.compatible.debezium.json.CompatibleDebeziumJsonDeserializationSchema;

import io.debezium.relational.TableId;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Base class of the incremental snapshot CDC sources.
 *
 * <p>Its readers and enumerator exchange {@link org.apache.seatunnel.api.source.SourceEvent}s
 * (finished snapshot split reports, their acknowledgements and the end of the snapshot phase), so
 * it is marked with {@link SupportCoordinate} to run one enumerator for all readers on engines that
 * would otherwise give every reader its own enumerator.
 */
@NoArgsConstructor
@Slf4j
public abstract class IncrementalSource<T, C extends SourceConfig>
        implements SeaTunnelSource<T, SourceSplitBase, PendingSplitsState>,
                SupportCoordinate,
                SupportSchemaChangeBehavior {

    static {
        // Load DriverManager first to avoid deadlock between DriverManager's
        // static initialization block and specific driver class's static
        // initialization block when two different driver classes are loading
        // concurrently using Class.forName while DriverManager is uninitialized
        // before.
        //
        // This could happen in JDK 8 but not above as driver loading has been
        // moved out of DriverManager's static initialization block since JDK 9.
        DriverManager.getDrivers();
    }

    protected ReadonlyConfig readonlyConfig;
    protected SourceConfig.Factory<C> configFactory;
    protected OffsetFactory offsetFactory;

    protected DataSourceDialect<C> dataSourceDialect;
    protected StartupConfig startupConfig;

    protected int incrementalParallelism;
    protected StopConfig stopConfig;
    protected List<CatalogTable> catalogTables;

    protected StopMode stopMode;
    protected DebeziumDeserializationSchema<T> deserializationSchema;
    protected SchemaChangeBehavior schemaChangeBehavior;

    protected IncrementalSource(ReadonlyConfig options, List<CatalogTable> catalogTables) {
        this.readonlyConfig = options;
        this.catalogTables = updateCatalogTableMetadata(catalogTables);
        this.startupConfig = getStartupConfig(readonlyConfig);
        this.stopConfig = getStopConfig(readonlyConfig);
        this.stopMode = stopConfig.getStopMode();
        this.schemaChangeBehavior = readonlyConfig.get(SourceOptions.SCHEMA_CHANGES_BEHAVIOR);
        this.incrementalParallelism = readonlyConfig.get(SourceOptions.INCREMENTAL_PARALLELISM);
        this.configFactory = createSourceConfigFactory(readonlyConfig);
        this.dataSourceDialect = createDataSourceDialect(readonlyConfig);
        this.deserializationSchema = createDebeziumDeserializationSchema(readonlyConfig);
        this.offsetFactory = createOffsetFactory(readonlyConfig);
    }

    protected StartupConfig getStartupConfig(ReadonlyConfig config) {
        return new StartupConfig(
                config.get(getStartupModeOption()),
                config.get(SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE),
                config.get(SourceOptions.STARTUP_SPECIFIC_OFFSET_POS),
                config.get(SourceOptions.STARTUP_TIMESTAMP));
    }

    private List<CatalogTable> updateCatalogTableMetadata(List<CatalogTable> catalogTables) {
        return catalogTables.stream()
                .map(
                        table -> {
                            if (DeserializeFormat.DEFAULT.equals(
                                    readonlyConfig.get(JdbcSourceOptions.FORMAT))) {
                                return CatalogTable.withMetadata(table, getMetadataColumns());
                            } else {
                                return table;
                            }
                        })
                .collect(Collectors.toList());
    }

    private MetadataSchema getMetadataColumns() {
        List<Column> metadata = new ArrayList<>();
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.EVENT_TIME.getName(),
                        BasicType.LONG_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.DELAY.getName(),
                        BasicType.LONG_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.BINLOG_FILE.getName(),
                        BasicType.STRING_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.BINLOG_POS.getName(),
                        BasicType.LONG_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.BINLOG_ROW.getName(),
                        BasicType.INT_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.GTID.getName(),
                        BasicType.STRING_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.SOURCE_TIMESTAMP.getName(),
                        BasicType.LONG_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        return MetadataSchema.builder().columns(metadata).build();
    }

    private StopConfig getStopConfig(ReadonlyConfig config) {
        return new StopConfig(
                config.get(getStopModeOption()),
                config.get(SourceOptions.STOP_SPECIFIC_OFFSET_FILE),
                config.get(SourceOptions.STOP_SPECIFIC_OFFSET_POS),
                config.get(SourceOptions.STOP_TIMESTAMP));
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        if (DeserializeFormat.COMPATIBLE_DEBEZIUM_JSON.equals(
                readonlyConfig.get(JdbcSourceOptions.FORMAT))) {
            return Collections.singletonList(
                    CatalogTableUtil.getCatalogTable(
                            "schema",
                            "default",
                            "default",
                            "default",
                            CompatibleDebeziumJsonDeserializationSchema.DEBEZIUM_DATA_ROW_TYPE));
        }
        return catalogTables;
    }

    public abstract Option<StartupMode> getStartupModeOption();

    public abstract Option<StopMode> getStopModeOption();

    public abstract SourceConfig.Factory<C> createSourceConfigFactory(ReadonlyConfig config);

    public abstract DebeziumDeserializationSchema<T> createDebeziumDeserializationSchema(
            ReadonlyConfig config);

    public abstract DataSourceDialect<C> createDataSourceDialect(ReadonlyConfig config);

    public abstract OffsetFactory createOffsetFactory(ReadonlyConfig config);

    public abstract Optional<String> driverName();

    /**
     * Resolves the captured tables that must be initialized with snapshot splits in mixed mode.
     *
     * <p>Only connectors that expose {@link StartupMode#MIXED} need to override this method.
     */
    protected Set<TableId> getMixedSnapshotTables(
            List<TableId> capturedTables, boolean isTableIdCaseSensitive) {
        throw new UnsupportedOperationException(
                "The mixed startup mode is not supported by " + getPluginName());
    }

    @Override
    public Boundedness getBoundedness() {
        return stopMode == StopMode.NEVER
                        && startupConfig.getStartupMode() != StartupMode.SNAPSHOT_ONLY
                ? Boundedness.UNBOUNDED
                : Boundedness.BOUNDED;
    }

    @Override
    public SchemaChangeBehavior getSchemaChangeBehavior() {
        return schemaChangeBehavior;
    }

    @SuppressWarnings("MagicNumber")
    @Override
    public SourceReader<T, SourceSplitBase> createReader(SourceReader.Context readerContext)
            throws Exception {
        // Load the JDBC driver in to DriverManager
        if (driverName().isPresent()) {
            try {
                Class.forName(driverName().get());
            } catch (Exception e) {
                log.warn("Failed to load JDBC driver: {}", driverName().get(), e);
            }
        }
        // create source config for the given subtask (e.g. unique server id)
        C sourceConfig = configFactory.create(readerContext.getIndexOfSubtask());
        BlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue =
                new LinkedBlockingQueue<>(2);

        SchemaChangeResolver schemaChangeResolver = deserializationSchema.getSchemaChangeResolver();
        Supplier<IncrementalSourceSplitReader<C>> splitReaderSupplier =
                () ->
                        new IncrementalSourceSplitReader<>(
                                readerContext.getIndexOfSubtask(),
                                dataSourceDialect,
                                sourceConfig,
                                schemaChangeResolver);
        return new IncrementalSourceReader<>(
                dataSourceDialect,
                elementsQueue,
                splitReaderSupplier,
                createRecordEmitter(sourceConfig, readerContext),
                new SourceReaderOptions(readonlyConfig),
                readerContext,
                sourceConfig,
                deserializationSchema);
    }

    protected RecordEmitter<SourceRecords, T, SourceSplitStateBase> createRecordEmitter(
            SourceConfig sourceConfig, SourceReader.Context context) {
        return new IncrementalSourceRecordEmitter<>(deserializationSchema, offsetFactory, context);
    }

    @Override
    public SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> createEnumerator(
            SourceSplitEnumerator.Context<SourceSplitBase> enumeratorContext) throws Exception {
        // Load the JDBC driver in to DriverManager
        if (driverName().isPresent()) {
            try {
                Class.forName(driverName().get());
            } catch (Exception e) {
                log.warn("Failed to load JDBC driver: {}", driverName().get(), e);
            }
        }
        C sourceConfig = configFactory.create(0);
        final List<TableId> remainingTables =
                dataSourceDialect.discoverDataCollections(sourceConfig);
        final SplitAssigner splitAssigner;
        SplitAssigner.Context<C> assignerContext =
                new SplitAssigner.Context<>(
                        sourceConfig,
                        new HashSet<>(remainingTables),
                        new HashMap<>(),
                        new HashMap<>());
        StartupMode startupMode = sourceConfig.getStartupConfig().getStartupMode();
        if (startupMode == StartupMode.MIXED) {
            try {
                boolean isTableIdCaseSensitive =
                        dataSourceDialect.isDataCollectionIdCaseSensitive(sourceConfig);
                Set<TableId> snapshotTables =
                        getMixedSnapshotTables(remainingTables, isTableIdCaseSensitive);
                Map<TableId, Offset> tableStartOffsets =
                        createMixedTableStartOffsets(sourceConfig, remainingTables, snapshotTables);
                logMixedStartupPolicy("Creating", snapshotTables, tableStartOffsets);
                splitAssigner =
                        new MixedSplitAssigner<>(
                                assignerContext,
                                enumeratorContext.currentParallelism(),
                                incrementalParallelism,
                                snapshotTables,
                                tableStartOffsets,
                                isTableIdCaseSensitive,
                                dataSourceDialect,
                                offsetFactory);
            } catch (Exception e) {
                throw new RuntimeException("Failed to create mixed startup split assigner", e);
            }
        } else if (startupMode == StartupMode.INITIAL || startupMode == StartupMode.SNAPSHOT_ONLY) {
            try {

                boolean isTableIdCaseSensitive =
                        dataSourceDialect.isDataCollectionIdCaseSensitive(sourceConfig);
                if (startupMode == StartupMode.SNAPSHOT_ONLY) {
                    splitAssigner =
                            new SnapshotOnlySplitAssigner<>(
                                    assignerContext,
                                    enumeratorContext.currentParallelism(),
                                    remainingTables,
                                    isTableIdCaseSensitive,
                                    dataSourceDialect);
                } else {
                    splitAssigner =
                            new HybridSplitAssigner<>(
                                    assignerContext,
                                    enumeratorContext.currentParallelism(),
                                    incrementalParallelism,
                                    remainingTables,
                                    isTableIdCaseSensitive,
                                    dataSourceDialect,
                                    offsetFactory);
                }
            } catch (Exception e) {
                throw new RuntimeException("Failed to discover captured tables for enumerator", e);
            }
        } else {
            splitAssigner =
                    new IncrementalSplitAssigner<>(
                            assignerContext, incrementalParallelism, offsetFactory);
        }

        return new IncrementalSourceEnumerator(enumeratorContext, splitAssigner);
    }

    @Override
    public SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> restoreEnumerator(
            SourceSplitEnumerator.Context<SourceSplitBase> enumeratorContext,
            PendingSplitsState checkpointState)
            throws Exception {
        // Load the JDBC driver in to DriverManager
        if (driverName().isPresent()) {
            try {
                Class.forName(driverName().get());
            } catch (Exception e) {
                log.warn("Failed to load JDBC driver: {}", driverName().get(), e);
            }
        }
        C sourceConfig = configFactory.create(0);
        StartupMode startupMode = sourceConfig.getStartupConfig().getStartupMode();
        validateRestoredState(startupMode, checkpointState);

        final SplitAssigner splitAssigner;
        if (startupMode == StartupMode.MIXED
                && !(checkpointState instanceof MixedPendingSplitsState)) {
            throw new IllegalArgumentException(
                    "The restored checkpoint was not created with the mixed startup mode.");
        }
        // The reverse direction must fail explicitly as well: a mixed checkpoint carries per-table
        // policies that no other startup mode can honor, so restoring it under another mode would
        // either fail later with a misleading message or silently keep the mixed semantics.
        if (startupMode != StartupMode.MIXED
                && checkpointState instanceof MixedPendingSplitsState) {
            throw new IllegalArgumentException(
                    String.format(
                            "The restored checkpoint was created with the mixed startup mode, but the current startup mode is '%s'.",
                            startupMode.name().toLowerCase()));
        }
        if (checkpointState instanceof MixedPendingSplitsState) {
            Set<TableId> capturedTables =
                    new HashSet<>(dataSourceDialect.discoverDataCollections(sourceConfig));
            MixedPendingSplitsState mixedCheckpointState =
                    (MixedPendingSplitsState) checkpointState;
            boolean isTableIdCaseSensitive =
                    dataSourceDialect.isDataCollectionIdCaseSensitive(sourceConfig);
            Set<TableId> snapshotTables =
                    getMixedSnapshotTables(new ArrayList<>(capturedTables), isTableIdCaseSensitive);
            Map<TableId, Offset> tableStartOffsets =
                    createMixedTableStartOffsets(
                            sourceConfig, new ArrayList<>(capturedTables), snapshotTables);
            validateMixedRestore(
                    capturedTables, snapshotTables, tableStartOffsets, mixedCheckpointState);
            logMixedStartupPolicy("Restoring", snapshotTables, tableStartOffsets);
            SnapshotPhaseState checkpointSnapshotState =
                    mixedCheckpointState.getSnapshotPhaseState();
            SplitAssigner.Context<C> assignerContext =
                    new SplitAssigner.Context<>(
                            sourceConfig,
                            capturedTables,
                            checkpointSnapshotState.getAssignedSplits(),
                            checkpointSnapshotState.getSplitCompletedOffsets());
            splitAssigner =
                    new MixedSplitAssigner<>(
                            assignerContext,
                            enumeratorContext.currentParallelism(),
                            incrementalParallelism,
                            mixedCheckpointState,
                            dataSourceDialect,
                            offsetFactory);
        } else if (checkpointState instanceof SnapshotPhaseState) {
            SnapshotPhaseState snapshotState = (SnapshotPhaseState) checkpointState;
            Set<TableId> capturedTables = getCheckpointCapturedTables(snapshotState);
            checkUnfinishedTablesAreConfigured(snapshotState);
            SplitAssigner.Context<C> assignerContext =
                    new SplitAssigner.Context<>(
                            sourceConfig,
                            capturedTables,
                            snapshotState.getAssignedSplits(),
                            snapshotState.getSplitCompletedOffsets());
            splitAssigner =
                    new SnapshotOnlySplitAssigner<>(
                            assignerContext,
                            enumeratorContext.currentParallelism(),
                            snapshotState,
                            dataSourceDialect);
        } else if (checkpointState instanceof HybridPendingSplitsState) {
            Set<TableId> capturedTables =
                    new HashSet<>(dataSourceDialect.discoverDataCollections(sourceConfig));
            HybridPendingSplitsState hybridCheckpointState =
                    restore(capturedTables, (HybridPendingSplitsState) checkpointState);
            SnapshotPhaseState checkpointSnapshotState =
                    hybridCheckpointState.getSnapshotPhaseState();
            SplitAssigner.Context<C> assignerContext =
                    new SplitAssigner.Context<>(
                            sourceConfig,
                            capturedTables,
                            checkpointSnapshotState.getAssignedSplits(),
                            checkpointSnapshotState.getSplitCompletedOffsets());
            splitAssigner =
                    new HybridSplitAssigner<>(
                            assignerContext,
                            enumeratorContext.currentParallelism(),
                            incrementalParallelism,
                            hybridCheckpointState,
                            dataSourceDialect,
                            offsetFactory);
        } else if (checkpointState instanceof IncrementalPhaseState) {
            Set<TableId> capturedTables =
                    new HashSet<>(dataSourceDialect.discoverDataCollections(sourceConfig));
            SplitAssigner.Context<C> assignerContext =
                    new SplitAssigner.Context<>(
                            sourceConfig, capturedTables, new HashMap<>(), new HashMap<>());
            splitAssigner =
                    new IncrementalSplitAssigner<>(
                            assignerContext,
                            incrementalParallelism,
                            offsetFactory,
                            (IncrementalPhaseState) checkpointState);
        } else {
            throw new UnsupportedOperationException(
                    "Unsupported restored PendingSplitsState: " + checkpointState);
        }
        return new IncrementalSourceEnumerator(enumeratorContext, splitAssigner);
    }

    /**
     * Builds the fixed lower bounds for mixed-mode tables that do not receive a snapshot.
     *
     * <p>The first incremental reader starts from the minimum of these bounds and the snapshot
     * watermarks. The stream fetcher then applies the per-table bounds before emitting records.
     */
    private Map<TableId, Offset> createMixedTableStartOffsets(
            C sourceConfig, List<TableId> capturedTables, Set<TableId> snapshotTables) {
        if (!sourceConfig.isExactlyOnce()) {
            throw new IllegalArgumentException(
                    "The mixed startup mode requires exactly_once to be true.");
        }
        if (incrementalParallelism != 1) {
            throw new IllegalArgumentException(
                    "The mixed startup mode requires incremental.parallelism to be 1.");
        }
        if (snapshotTables.isEmpty()) {
            throw new IllegalArgumentException(
                    "The mixed startup mode requires at least one snapshot table.");
        }
        if (!capturedTables.containsAll(snapshotTables)) {
            throw new IllegalArgumentException(
                    "The configured mixed startup snapshot tables are not captured by this source.");
        }
        Set<TableId> incrementalTables = new HashSet<>(capturedTables);
        incrementalTables.removeAll(snapshotTables);
        if (incrementalTables.isEmpty()) {
            throw new IllegalArgumentException(
                    "The mixed startup mode requires at least one table without a snapshot.");
        }
        Offset startupOffset = sourceConfig.getStartupConfig().getStartupOffset(offsetFactory);
        if (startupOffset == null) {
            throw new IllegalArgumentException(
                    "The mixed startup mode requires a specific startup offset.");
        }
        Map<TableId, Offset> tableStartOffsets = new HashMap<>();
        incrementalTables.forEach(tableId -> tableStartOffsets.put(tableId, startupOffset));
        return tableStartOffsets;
    }

    /**
     * Logs the resolved mixed startup policy once per enumerator creation or restore, so a
     * misconfigured {@code startup.snapshot-table-names} can be diagnosed from the job log without
     * inspecting checkpoint state. Only table names and the binlog offset are logged.
     */
    private void logMixedStartupPolicy(
            String action, Set<TableId> snapshotTables, Map<TableId, Offset> tableStartOffsets) {
        Offset specificOffset = tableStartOffsets.values().stream().findFirst().orElse(null);
        log.info(
                "{} mixed startup split assigner: snapshot tables {}, tables streamed from offset {}: {}",
                action,
                snapshotTables,
                specificOffset,
                tableStartOffsets.keySet());
    }

    /**
     * Rejects a restore when table membership or table-specific boundaries changed since the
     * checkpoint was created.
     */
    private void validateMixedRestore(
            Set<TableId> capturedTables,
            Set<TableId> snapshotTables,
            Map<TableId, Offset> tableStartOffsets,
            MixedPendingSplitsState checkpointState) {
        Set<TableId> checkpointCapturedTables = new HashSet<>(checkpointState.getSnapshotTables());
        checkpointCapturedTables.addAll(checkpointState.getTableStartOffsets().keySet());
        if (!checkpointCapturedTables.equals(capturedTables)) {
            throw new IllegalArgumentException(
                    "The captured tables changed since the mixed startup checkpoint was created.");
        }
        if (!checkpointState.getSnapshotTables().equals(snapshotTables)) {
            throw new IllegalArgumentException(
                    "The configured mixed startup snapshot tables changed since the checkpoint was created.");
        }
        if (!checkpointState.getTableStartOffsets().equals(tableStartOffsets)) {
            throw new IllegalArgumentException(
                    "The configured mixed startup offsets changed since the checkpoint was created.");
        }
    }

    private static void validateRestoredState(
            StartupMode startupMode, PendingSplitsState checkpointState) {
        boolean snapshotOnlyMode = startupMode == StartupMode.SNAPSHOT_ONLY;
        boolean snapshotOnlyState = checkpointState instanceof SnapshotPhaseState;
        if (snapshotOnlyMode != snapshotOnlyState) {
            throw new IllegalStateException(
                    String.format(
                            "Cannot restore startup mode '%s' from checkpoint state '%s'. Changing "
                                    + "startup.mode across a restore is not supported; submit a new job instead.",
                            startupMode, checkpointState.getClass().getSimpleName()));
        }
    }

    /**
     * Rejects a snapshot-only restore whose checkpoint still has data to read from a table that is
     * not configured or no longer exists. The checkpointed table set is authoritative on this path,
     * so such a table would still be split and read, while the readers no longer capture or convert
     * it, and the job would fail again on every restart from the same checkpoint. Tables whose
     * splits are all finished are not read again and are not checked.
     *
     * <p>A table is configured when its id equals the id of a configured table, built as the
     * dialects build the table map their readers look tables up in ({@link
     * CatalogTableUtils#convertTables}). That lookup is exact, so the check does not fold case: a
     * checkpointed {@code public.Orders} does not match a configured {@code public.orders}, which
     * is another table in a case-sensitive database such as PostgreSQL.
     */
    private void checkUnfinishedTablesAreConfigured(SnapshotPhaseState snapshotState) {
        if (catalogTables == null || catalogTables.isEmpty()) {
            return;
        }
        Set<TableId> configuredTables = CatalogTableUtils.convertTables(catalogTables).keySet();
        List<String> unconfiguredTables =
                getUnfinishedTables(snapshotState).stream()
                        .filter(tableId -> !configuredTables.contains(tableId))
                        .map(TableId::toString)
                        .sorted()
                        .collect(Collectors.toList());
        if (!unconfiguredTables.isEmpty()) {
            throw new IllegalStateException(
                    String.format(
                            "Cannot restore the snapshot-only job: the checkpoint has unread data of "
                                    + "tables that are not in the current table list or no longer exist: %s. "
                                    + "Changing the captured tables across a restore is not supported; "
                                    + "submit a new job instead.",
                            unconfiguredTables));
        }
    }

    /** Tables of the checkpoint that are not split yet or have a split that is not finished. */
    private static Set<TableId> getUnfinishedTables(SnapshotPhaseState snapshotState) {
        Set<TableId> unfinishedTables = new HashSet<>(snapshotState.getRemainingTables());
        snapshotState.getRemainingSplits().stream()
                .map(SnapshotSplit::getTableId)
                .forEach(unfinishedTables::add);
        snapshotState.getAssignedSplits().values().stream()
                .filter(
                        split ->
                                !snapshotState
                                        .getSplitCompletedOffsets()
                                        .containsKey(split.splitId()))
                .map(SnapshotSplit::getTableId)
                .forEach(unfinishedTables::add);
        return unfinishedTables;
    }

    private static Set<TableId> getCheckpointCapturedTables(SnapshotPhaseState snapshotState) {
        Set<TableId> checkpointTables = new HashSet<>(snapshotState.getAlreadyProcessedTables());
        checkpointTables.addAll(snapshotState.getRemainingTables());
        snapshotState.getRemainingSplits().stream()
                .map(SnapshotSplit::getTableId)
                .forEach(checkpointTables::add);
        snapshotState.getAssignedSplits().values().stream()
                .map(SnapshotSplit::getTableId)
                .forEach(checkpointTables::add);
        return checkpointTables;
    }

    private HybridPendingSplitsState restore(
            Set<TableId> capturedTables, HybridPendingSplitsState checkpointState) {
        SnapshotPhaseState checkpointSnapshotState = checkpointState.getSnapshotPhaseState();
        Set<TableId> checkpointCapturedTables =
                getCheckpointCapturedTables(checkpointSnapshotState);
        Set<TableId> newTables = Sets.difference(capturedTables, checkpointCapturedTables);
        Set<TableId> deletedTables = Sets.difference(checkpointCapturedTables, capturedTables);

        checkpointSnapshotState.getRemainingTables().addAll(newTables);
        checkpointSnapshotState.getRemainingTables().removeAll(deletedTables);
        checkpointSnapshotState.getAlreadyProcessedTables().removeAll(deletedTables);
        Set<String> deletedSplitIds = new HashSet<>();
        Iterator<SnapshotSplit> splitIterator =
                checkpointSnapshotState.getRemainingSplits().iterator();
        while (splitIterator.hasNext()) {
            SnapshotSplit split = splitIterator.next();
            if (deletedTables.contains(split.getTableId())) {
                splitIterator.remove();
                deletedSplitIds.add(split.splitId());
            }
        }
        for (Map.Entry<String, SnapshotSplit> entry :
                checkpointSnapshotState.getAssignedSplits().entrySet()) {
            SnapshotSplit split = entry.getValue();
            if (deletedTables.contains(split.getTableId())) {
                deletedSplitIds.add(entry.getKey());
            }
        }
        deletedSplitIds.forEach(
                splitId -> {
                    checkpointSnapshotState.getAssignedSplits().remove(splitId);
                    checkpointSnapshotState.getSplitCompletedOffsets().remove(splitId);
                });

        IncrementalPhaseState incrementalPhaseState = checkpointState.getIncrementalPhaseState();
        if (incrementalPhaseState != null
                && incrementalPhaseState.isSplitAssigned()
                && !incrementalPhaseState.isAssignedTablesCheckpointed()) {
            Set<TableId> legacyAssignedTables =
                    new LinkedHashSet<>(
                            Sets.intersection(checkpointCapturedTables, capturedTables));
            incrementalPhaseState =
                    new IncrementalPhaseState(
                            incrementalPhaseState.getStartupOffset(),
                            incrementalPhaseState.getStopOffset(),
                            true,
                            incrementalPhaseState.getRemainingSplits(),
                            legacyAssignedTables);
        }

        if ((!checkpointSnapshotState.getRemainingTables().isEmpty()
                        || !checkpointSnapshotState.getRemainingSplits().isEmpty())
                && checkpointSnapshotState.isAssignerCompleted()) {
            // If there are still unprocessed tables or splits, and the assigner has completed, the
            // assigner status needs to be reset
            return new HybridPendingSplitsState(
                    new SnapshotPhaseState(
                            checkpointSnapshotState.getAlreadyProcessedTables(),
                            checkpointSnapshotState.getRemainingSplits(),
                            checkpointSnapshotState.getAssignedSplits(),
                            checkpointSnapshotState.getSplitCompletedOffsets(),
                            false,
                            checkpointSnapshotState.getRemainingTables(),
                            checkpointSnapshotState.isTableIdCaseSensitive(),
                            checkpointSnapshotState.isRemainingTablesCheckpointed()),
                    incrementalPhaseState);
        }
        if (incrementalPhaseState != checkpointState.getIncrementalPhaseState()) {
            return new HybridPendingSplitsState(checkpointSnapshotState, incrementalPhaseState);
        }
        return checkpointState;
    }
}
