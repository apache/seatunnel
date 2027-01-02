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

package org.apache.seatunnel.connectors.cdc.debezium.row;

import org.apache.seatunnel.api.event.EventType;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableCommentEvent;
import org.apache.seatunnel.api.table.schema.event.CreateTableEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.exception.SchemaEvolutionErrorCode;
import org.apache.seatunnel.api.table.schema.exception.SchemaEvolutionException;
import org.apache.seatunnel.api.table.schema.handler.TableSchemaChangeEventDispatcher;
import org.apache.seatunnel.api.table.schema.handler.TableSchemaChangeEventHandler;
import org.apache.seatunnel.api.table.type.MetadataUtil;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.cdc.base.schema.SchemaChangeEventFilter;
import org.apache.seatunnel.connectors.cdc.base.schema.SchemaChangeResolver;
import org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils;
import org.apache.seatunnel.connectors.cdc.debezium.AbstractDebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.cdc.debezium.ConnectTableChangeSerializer;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationConverterFactory;
import org.apache.seatunnel.connectors.cdc.debezium.MetadataConverter;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.data.Envelope;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isSchemaChangeAfterWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isSchemaChangeBeforeWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isDataChangeRecord;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isSchemaChangeEvent;
import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkNotNull;

/** Deserialization schema from Debezium object to {@link SeaTunnelRow}. */
@Slf4j
public final class SeaTunnelRowDebeziumDeserializeSchema
        extends AbstractDebeziumDeserializationSchema<SeaTunnelRow> {
    private static final long serialVersionUID = 1L;
    private static final String RUNTIME_TABLE_MARKER = "seatunnel.cdc.binlog-created-table";
    static final int MAX_RUNTIME_TABLES = 1000;

    /**
     * Identifies binlog-admitted tables even when savepoint planning includes them in the catalog.
     */
    public static boolean isRuntimeTable(CatalogTable table) {
        return "true".equals(table.getOptions().get(RUNTIME_TABLE_MARKER));
    }

    private static final String DEFAULT_TABLE_NAME_KEY = null;

    private final MetadataConverter[] metadataConverters;
    private final ZoneId serverTimeZone;
    private final DebeziumDeserializationConverterFactory userDefinedConverterFactory;
    private final SchemaChangeResolver schemaChangeResolver;
    private final SchemaChangeEventFilter schemaChangeEventFilter;
    private final TableSchemaChangeEventHandler tableSchemaChangeHandler;

    /**
     * Whether CREATE TABLE records from the binlog should register tables that were not known when
     * the reader was initialized.
     */
    private final boolean scanBinlogNewlyAddedTableEnabled;

    /**
     * Converts Debezium table metadata from a schema change record to a SeaTunnel catalog table.
     */
    private final TableChangeCatalogTableConverter tableChangeCatalogTableConverter;

    // Two-part runtime IDs are catalog/table in MySQL and schema/table by default.
    private final boolean runtimeTableIdCatalogFirst;

    /** The initial catalog owns these routes even when their CREATE is replayed from binlog. */
    private final Set<TablePath> startupTablePaths;

    private List<CatalogTable> tables;
    private Map<String, SeaTunnelRowDebeziumDeserializationConverters> tableRowConverters;
    /** Tables discovered from CREATE TABLE records that still need create-table events emitted. */
    private final List<CatalogTable> pendingCreateTables = new ArrayList<>();

    private List<CatalogTable> pendingRestoreTables = Collections.emptyList();

    /**
     * Runtime-admitted tables restored from checkpoint metadata whose {@link CreateTableEvent} must
     * be re-established downstream before the first resumed record is emitted.
     */
    private List<CatalogTable> pendingRestoreCreateTables = Collections.emptyList();

    SeaTunnelRowDebeziumDeserializeSchema(
            MetadataConverter[] metadataConverters,
            List<CatalogTable> tables,
            ZoneId serverTimeZone,
            DebeziumDeserializationConverterFactory userDefinedConverterFactory,
            SchemaChangeResolver schemaChangeResolver,
            SchemaChangeEventFilter schemaChangeEventFilter,
            boolean scanBinlogNewlyAddedTableEnabled,
            TableChangeCatalogTableConverter tableChangeCatalogTableConverter,
            boolean runtimeTableIdCatalogFirst,
            Map<TableId, Struct> tableIdTableChangeMap) {
        super(tableIdTableChangeMap);
        this.metadataConverters = metadataConverters;
        this.serverTimeZone = serverTimeZone;
        this.userDefinedConverterFactory = userDefinedConverterFactory;
        this.tables = checkNotNull(tables);
        this.startupTablePaths =
                tables.stream()
                        .filter(
                                table ->
                                        !scanBinlogNewlyAddedTableEnabled || !isRuntimeTable(table))
                        .map(CatalogTable::getTablePath)
                        .collect(Collectors.toSet());
        this.schemaChangeResolver = schemaChangeResolver;
        this.schemaChangeEventFilter = schemaChangeEventFilter;
        this.scanBinlogNewlyAddedTableEnabled = scanBinlogNewlyAddedTableEnabled;
        this.tableChangeCatalogTableConverter = tableChangeCatalogTableConverter;
        this.runtimeTableIdCatalogFirst = runtimeTableIdCatalogFirst;
        this.tableSchemaChangeHandler = new TableSchemaChangeEventDispatcher();
        this.tableRowConverters =
                createTableRowConverters(
                        tables, metadataConverters, serverTimeZone, userDefinedConverterFactory);
    }

    @Override
    protected void handleTableChangeStruct(Struct tableChangeStruct) {
        if (!scanBinlogNewlyAddedTableEnabled || tableChangeCatalogTableConverter == null) {
            return;
        }
        TableChanges tableChanges =
                new ConnectTableChangeSerializer()
                        .deserialize(
                                Collections.singletonList(tableChangeStruct),
                                runtimeTableIdCatalogFirst);
        tableChanges.forEach(
                tableChange -> {
                    if (tableChange.getType() != TableChanges.TableChangeType.CREATE) {
                        return;
                    }
                    TableId id = tableChange.getId();
                    TablePath path = TablePath.of(id.catalog(), id.schema(), id.table());
                    // Startup tables may have user-supplied metadata and use the JDBC catalog
                    // representation. Only routes admitted by this reader use the binlog schema.
                    if (startupTablePaths.contains(path)) {
                        return;
                    }
                    CatalogTable registered =
                            Stream.concat(tables.stream(), pendingCreateTables.stream())
                                    .filter(table -> table.getTablePath().equals(path))
                                    .findFirst()
                                    .orElse(null);
                    CatalogTable catalogTable;
                    try {
                        catalogTable = tableChangeCatalogTableConverter.convert(tableChange);
                    } catch (IllegalArgumentException e) {
                        if (registered != null) {
                            throw new SchemaEvolutionException(
                                    SchemaEvolutionErrorCode.INVALID_SCHEMA_STRUCTURE,
                                    "Cannot reuse the registered CDC schema for CREATE TABLE "
                                            + path
                                            + ": the incoming schema is unsupported",
                                    e);
                        }
                        log.warn(
                                "Skip newly added CDC table {} because its identifier or schema is unsupported",
                                tableChange.getId(),
                                e);
                        return;
                    }
                    if (catalogTable == null) {
                        return;
                    }
                    if (registered != null) {
                        // A compatible replay can reuse the route. Re-creating a table with a
                        // different schema requires replacing both the converter and sink writer.
                        if (!hasCompatibleCreateSchema(registered, catalogTable)) {
                            throw new SchemaEvolutionException(
                                    SchemaEvolutionErrorCode.INVALID_SCHEMA_STRUCTURE,
                                    "Cannot reuse the registered CDC schema for CREATE TABLE "
                                            + path
                                            + ": the incoming schema differs");
                        }
                        return;
                    }
                    if (tables.size() - startupTablePaths.size() + pendingCreateTables.size()
                            >= MAX_RUNTIME_TABLES) {
                        throw new IllegalStateException(
                                "Runtime CDC table limit ("
                                        + MAX_RUNTIME_TABLES
                                        + ") reached while registering "
                                        + path);
                    }
                    Map<String, String> options = new HashMap<>(catalogTable.getOptions());
                    options.put(RUNTIME_TABLE_MARKER, "true");
                    pendingCreateTables.add(
                            CatalogTable.of(
                                    catalogTable.getTableId(),
                                    catalogTable.getTableSchema(),
                                    options,
                                    catalogTable.getPartitionKeys(),
                                    catalogTable.getComment(),
                                    catalogTable.getCatalogName(),
                                    catalogTable.getMetadataSchema()));
                });
    }

    @Override
    protected boolean shouldCheckpointTableHistory(TableId id) {
        if (!scanBinlogNewlyAddedTableEnabled) {
            return true;
        }
        TablePath path = TablePath.of(id.catalog(), id.schema(), id.table());
        return startupTablePaths.contains(path)
                || tables.stream().anyMatch(table -> path.equals(table.getTablePath()));
    }

    private static boolean hasCompatibleCreateSchema(
            CatalogTable registered, CatalogTable incoming) {
        TableSchema current = registered.getTableSchema();
        TableSchema next = incoming.getTableSchema();
        // JDBC metadata and the binlog converter can use different names for the same key.
        return current.getColumns().equals(next.getColumns())
                && Objects.equals(primaryKeyColumns(current), primaryKeyColumns(next));
    }

    private static List<String> primaryKeyColumns(TableSchema schema) {
        PrimaryKey primaryKey = schema.getPrimaryKey();
        return primaryKey == null ? Collections.emptyList() : primaryKey.getColumnNames();
    }

    @Override
    public void deserialize(SourceRecord record, Collector<SeaTunnelRow> collector)
            throws Exception {
        emitPendingRestoreSchemaEvents(collector);
        try {
            super.deserialize(record, collector);
        } finally {
            pendingCreateTables.clear();
        }

        if (isSchemaChangeBeforeWatermarkEvent(record)) {
            collector.markSchemaChangeBeforeCheckpoint();
            return;
        }
        if (isSchemaChangeAfterWatermarkEvent(record)) {
            collector.markSchemaChangeAfterCheckpoint();
            return;
        }
        if (isSchemaChangeEvent(record)) {
            return;
        }

        if (isDataChangeRecord(record)) {
            deserializeDataChangeRecord(record, collector);
            return;
        }

        log.debug("Unsupported record {}, just skip.", record);
    }

    @Override
    protected void handleSchemaChangeRecord(
            SourceRecord record, Collector<SeaTunnelRow> collector) {
        if (emitPendingCreateTableEvents(record, collector)) {
            return;
        }
        SchemaChangeEvent schemaChangeEvent = null;
        try {
            if (schemaChangeResolver != null) {
                schemaChangeEvent = schemaChangeResolver.resolve(record, tables);
            }
        } catch (SchemaEvolutionException e) {
            // A resolver uses SchemaEvolutionException only when continuing would make the
            // produced row schema diverge from the source relation. Keep generic parser failures
            // backward-compatible, but fail fast for an explicitly classified schema error.
            throw e;
        } catch (Exception e) {
            log.warn("Failed to resolve schemaChangeEvent, just skip.", e);
            return;
        }
        if (schemaChangeEvent == null) {
            log.warn("Unsupported resolve schemaChangeEvent {}, just skip.", record);
            return;
        }

        // Filter before updating the produced schema, so the produced row shape stays in lockstep
        // with the (filtered) sink schema. Only surviving events are applied below.
        if (schemaChangeEventFilter != null) {
            schemaChangeEvent = schemaChangeEventFilter.filter(schemaChangeEvent);
        }
        if (schemaChangeEvent == null) {
            log.debug(
                    "Schema change event is fully filtered out by schema-changes.include/exclude, not applied to schema and not sent downstream.");
            return;
        }

        boolean tableExist = false;
        List<CatalogTable> updatedTables = new ArrayList<>(tables);
        for (int i = 0; i < tables.size(); i++) {
            CatalogTable changeBefore = tables.get(i);
            if (!schemaChangeEvent.tablePath().equals(changeBefore.getTablePath())) {
                continue;
            }

            tableExist = true;
            log.debug(
                    "Table[{}] change before: {}",
                    schemaChangeEvent.tablePath(),
                    changeBefore.getTableSchema());

            CatalogTable changeAfter = null;
            if (EventType.SCHEMA_CHANGE_UPDATE_COLUMNS.equals(schemaChangeEvent.getEventType())) {
                AlterTableColumnsEvent alterTableColumnsEvent =
                        (AlterTableColumnsEvent) schemaChangeEvent;
                for (AlterTableColumnEvent event : alterTableColumnsEvent.getEvents()) {
                    TableSchema changeAfterSchema =
                            tableSchemaChangeHandler
                                    .reset(changeBefore.getTableSchema())
                                    .apply(event);
                    changeAfter =
                            CatalogTable.of(
                                    changeBefore.getTableId(),
                                    changeAfterSchema,
                                    changeBefore.getOptions(),
                                    changeBefore.getPartitionKeys(),
                                    getChangeAfterTableComment(changeBefore, event));
                    event.setChangeAfter(changeAfter);

                    changeBefore = changeAfter;
                }
            } else {
                TableSchema changeAfterSchema =
                        tableSchemaChangeHandler
                                .reset(changeBefore.getTableSchema())
                                .apply(schemaChangeEvent);
                changeAfter =
                        CatalogTable.of(
                                changeBefore.getTableId(),
                                changeAfterSchema,
                                changeBefore.getOptions(),
                                changeBefore.getPartitionKeys(),
                                getChangeAfterTableComment(changeBefore, schemaChangeEvent));
            }
            updatedTables.set(i, changeAfter);
            schemaChangeEvent.setChangeAfter(changeAfter);
            log.debug(
                    "Table[{}] change after: {}",
                    schemaChangeEvent.tablePath(),
                    changeAfter.getTableSchema());
            break;
        }
        if (!tableExist) {
            log.error(
                    "Not found table {}, skip schema change event {}",
                    schemaChangeEvent.tablePath());
        }
        Map<String, SeaTunnelRowDebeziumDeserializationConverters> updatedConverters =
                createTableRowConverters(
                        updatedTables,
                        metadataConverters,
                        serverTimeZone,
                        userDefinedConverterFactory);
        collector.collect(schemaChangeEvent);
        tables = updatedTables;
        tableRowConverters = updatedConverters;
    }

    /**
     * Emits create-table schema events for tables that were registered from Debezium CREATE TABLE
     * metadata earlier in the same source record.
     */
    private boolean emitPendingCreateTableEvents(
            SourceRecord record, Collector<SeaTunnelRow> collector) {
        if (pendingCreateTables.isEmpty()) {
            return false;
        }
        String ddl = SourceRecordUtils.getDdl(record);
        List<CatalogTable> updatedTables = new ArrayList<>(tables);
        updatedTables.addAll(pendingCreateTables);
        Map<String, SeaTunnelRowDebeziumDeserializationConverters> updatedConverters =
                createTableRowConverters(
                        updatedTables,
                        metadataConverters,
                        serverTimeZone,
                        userDefinedConverterFactory);
        for (CatalogTable catalogTable : pendingCreateTables) {
            // Runtime table registration is a control event, not a filterable schema change. The
            // table and its row converter have been validated, and every following DML record
            // depends on the downstream row type and sink
            // writer this event creates. Applying schema-changes.include/exclude here (a nonempty
            // include list has no canonical name for CREATE) would keep the rows but drop the
            // event, and the engine would then dereference a missing row type on the first row.
            // The filter only governs column-level DDL of captured tables; see
            // SchemaChangeEventFilter.
            emitCreateTableEvent(catalogTable, ddl, collector);
            log.info("Registered newly added CDC table {}", catalogTable.getTablePath());
        }
        tables = updatedTables;
        tableRowConverters = updatedConverters;
        return true;
    }

    /** Builds and emits the CREATE control event that registers {@code catalogTable} downstream. */
    private void emitCreateTableEvent(
            CatalogTable catalogTable, String ddl, Collector<SeaTunnelRow> collector) {
        CreateTableEvent createTableEvent =
                new CreateTableEvent(catalogTable.getTableId(), catalogTable);
        createTableEvent.setStatement(ddl);
        createTableEvent.setSourceDialectName(catalogTable.getTableId().getCatalogName());
        collector.collect(createTableEvent);
    }

    private String getChangeAfterTableComment(
            CatalogTable changeBefore, SchemaChangeEvent schemaChangeEvent) {
        if (schemaChangeEvent instanceof AlterTableCommentEvent) {
            return ((AlterTableCommentEvent) schemaChangeEvent).getNewComment();
        }
        return changeBefore.getComment();
    }

    private void deserializeDataChangeRecord(SourceRecord record, Collector<SeaTunnelRow> collector)
            throws Exception {
        Envelope.Operation operation = Envelope.operationFor(record);
        Struct messageStruct = (Struct) record.value();
        Schema valueSchema = record.valueSchema();
        TablePath tablePath = SourceRecordUtils.getTablePath(record);
        String tableId = tablePath.toString();
        SeaTunnelRowDebeziumDeserializationConverters converters;
        if (tables.size() > 1) {
            converters = tableRowConverters.get(tableId);
            if (converters == null) {
                log.debug(
                        "Ignore newly added table {} because scan.binlog.newly-added-table.enabled is disabled or the table schema has not been registered yet",
                        tableId);
                return;
            }
        } else {
            if (tables.isEmpty() || !tables.get(0).getTablePath().equals(tablePath)) {
                log.debug(
                        "Ignore table {} because the single-table deserializer is initialized for {}",
                        tablePath,
                        tables.isEmpty() ? "<empty>" : tables.get(0).getTablePath());
                return;
            }
            converters = tableRowConverters.get(DEFAULT_TABLE_NAME_KEY);
        }
        Long fetchTimestamp = SourceRecordUtils.getFetchTimestamp(record);
        Long messageTimestamp = SourceRecordUtils.getMessageTimestamp(record);
        long delay = -1L;
        if (fetchTimestamp != null && messageTimestamp != null) {
            delay = fetchTimestamp - messageTimestamp;
        }
        // Extract binlog position once per record — same source struct for all rows in the event
        String binlogFile = SourceRecordUtils.getBinlogFile(record);
        Long binlogPos = SourceRecordUtils.getBinlogPos(record);
        Integer binlogRow = SourceRecordUtils.getBinlogRow(record);
        String gtid = SourceRecordUtils.getGtid(record);
        if (operation == Envelope.Operation.CREATE || operation == Envelope.Operation.READ) {
            SeaTunnelRow insert = extractAfterRow(converters, record, messageStruct, valueSchema);
            insert.setRowKind(RowKind.INSERT);
            insert.setTableId(tableId);
            MetadataUtil.setDelay(insert, delay);
            MetadataUtil.setEventTime(insert, fetchTimestamp);
            MetadataUtil.setSourceTimestamp(insert, messageTimestamp);
            MetadataUtil.setBinlogFile(insert, binlogFile);
            MetadataUtil.setBinlogPos(insert, binlogPos);
            MetadataUtil.setBinlogRow(insert, binlogRow);
            MetadataUtil.setGtid(insert, gtid);
            collector.collect(insert);
        } else if (operation == Envelope.Operation.DELETE) {
            SeaTunnelRow delete = extractBeforeRow(converters, record, messageStruct, valueSchema);
            delete.setRowKind(RowKind.DELETE);
            delete.setTableId(tableId);
            MetadataUtil.setDelay(delete, delay);
            MetadataUtil.setEventTime(delete, fetchTimestamp);
            MetadataUtil.setSourceTimestamp(delete, messageTimestamp);
            MetadataUtil.setBinlogFile(delete, binlogFile);
            MetadataUtil.setBinlogPos(delete, binlogPos);
            MetadataUtil.setBinlogRow(delete, binlogRow);
            MetadataUtil.setGtid(delete, gtid);
            collector.collect(delete);
        } else if (operation == Envelope.Operation.UPDATE) {
            SeaTunnelRow before = extractBeforeRow(converters, record, messageStruct, valueSchema);
            before.setRowKind(RowKind.UPDATE_BEFORE);
            before.setTableId(tableId);
            MetadataUtil.setDelay(before, delay);
            MetadataUtil.setEventTime(before, fetchTimestamp);
            MetadataUtil.setSourceTimestamp(before, messageTimestamp);
            MetadataUtil.setBinlogFile(before, binlogFile);
            MetadataUtil.setBinlogPos(before, binlogPos);
            MetadataUtil.setBinlogRow(before, binlogRow);
            MetadataUtil.setGtid(before, gtid);
            collector.collect(before);

            SeaTunnelRow after = extractAfterRow(converters, record, messageStruct, valueSchema);
            after.setRowKind(RowKind.UPDATE_AFTER);
            after.setTableId(tableId);
            MetadataUtil.setDelay(after, delay);
            MetadataUtil.setEventTime(after, fetchTimestamp);
            MetadataUtil.setSourceTimestamp(after, messageTimestamp);
            MetadataUtil.setBinlogFile(after, binlogFile);
            MetadataUtil.setBinlogPos(after, binlogPos);
            MetadataUtil.setBinlogRow(after, binlogRow);
            MetadataUtil.setGtid(after, gtid);
            collector.collect(after);
        } else {
            log.warn("Received {} operation, skip", operation);
        }
    }

    private SeaTunnelRow extractAfterRow(
            SeaTunnelRowDebeziumDeserializationConverters runtimeConverter,
            SourceRecord record,
            Struct value,
            Schema valueSchema)
            throws Exception {

        Schema afterSchema = valueSchema.field(Envelope.FieldName.AFTER).schema();
        Struct after = value.getStruct(Envelope.FieldName.AFTER);
        return runtimeConverter.convert(record, after, afterSchema);
    }

    private SeaTunnelRow extractBeforeRow(
            SeaTunnelRowDebeziumDeserializationConverters runtimeConverter,
            SourceRecord record,
            Struct value,
            Schema valueSchema)
            throws Exception {

        Schema beforeSchema = valueSchema.field(Envelope.FieldName.BEFORE).schema();
        Struct before = value.getStruct(Envelope.FieldName.BEFORE);
        return runtimeConverter.convert(record, before, beforeSchema);
    }

    @Override
    public List<CatalogTable> getProducedType() {
        return tables;
    }

    @Override
    public SchemaChangeResolver getSchemaChangeResolver() {
        return schemaChangeResolver;
    }

    @Override
    public void restoreCheckpointProducedType(List<CatalogTable> checkpointDataType) {
        // If checkpointDataType is null, it indicates that DDL changes are not supported.
        // Therefore, we need to use the latest table structure to ensure that data from newly added
        // columns can be parsed correctly.
        if (schemaChangeResolver == null) {
            return;
        }

        Map<TablePath, CatalogTable> latestTableMap =
                this.tables.stream()
                        .collect(
                                Collectors.toMap(
                                        CatalogTable::getTablePath,
                                        t -> t,
                                        (left, right) -> right,
                                        LinkedHashMap::new));
        Map<TablePath, CatalogTable> restoreTableMap =
                checkpointDataType.stream()
                        .collect(Collectors.toMap(CatalogTable::getTablePath, t -> t));
        List<CatalogTable> restoreEvents = new ArrayList<>();
        List<CatalogTable> restoreCreateTables = new ArrayList<>();
        for (TablePath tablePath : restoreTableMap.keySet()) {
            CatalogTable latestTable = latestTableMap.get(tablePath);
            CatalogTable restoreTable = restoreTableMap.get(tablePath);
            if (latestTable == null) {
                if (scanBinlogNewlyAddedTableEnabled) {
                    // Restore-admission reasoning: the restored reader is rebuilt from the
                    // submitted source catalog, which predates every table admitted from a binlog
                    // CREATE after startup, so "absent from the initial catalog" does not mean
                    // "deleted" here. The checkpoint is the only place that still carries that
                    // table's schema; dropping it would make deserializeDataChangeRecord silently
                    // ignore every resumed row of the table. Debezium does not replay the CREATE
                    // either (it is before the restart offset), so the downstream row type and
                    // sink writer are re-established by emitting a CreateTableEvent before the
                    // first resumed record; sinks treat a replayed CREATE as idempotent. A table
                    // dropped or excluded while the job was stopped is pruned from the checkpoint
                    // tables by the reader against the live captured set before this method runs,
                    // so it is not re-admitted here.
                    log.info(
                            "Restore runtime-admitted table[{}] from checkpoint: {}",
                            tablePath,
                            restoreTable.getSeaTunnelRowType());
                    latestTableMap.put(tablePath, restoreTable);
                    restoreCreateTables.add(restoreTable);
                    continue;
                }
                log.info("Ignore restore table[{}] has been deleted.", tablePath);
                continue;
            }

            log.info("Table[{}] restore before: {}", tablePath, latestTable.getSeaTunnelRowType());
            latestTableMap.put(tablePath, restoreTable);
            log.info("Table[{}] restore after: {}", tablePath, restoreTable.getSeaTunnelRowType());
            if (scanBinlogNewlyAddedTableEnabled && isRuntimeTable(restoreTable)) {
                restoreCreateTables.add(restoreTable);
            } else if (!latestTable
                    .getSeaTunnelRowType()
                    .equals(restoreTable.getSeaTunnelRowType())) {
                restoreEvents.add(restoreTable);
            }
        }
        this.tables = new ArrayList<>(latestTableMap.values());
        this.pendingRestoreTables = restoreEvents;
        this.pendingRestoreCreateTables = restoreCreateTables;
        this.tableRowConverters =
                createTableRowConverters(
                        tables, metadataConverters, serverTimeZone, userDefinedConverterFactory);
    }

    private void emitPendingRestoreSchemaEvents(Collector<SeaTunnelRow> collector) {
        List<CatalogTable> restoreCreateTables = pendingRestoreCreateTables;
        if (!restoreCreateTables.isEmpty()) {
            pendingRestoreCreateTables = Collections.emptyList();
            for (CatalogTable restoreCreateTable : restoreCreateTables) {
                log.info(
                        "Emit create table event for runtime-admitted table[{}] restored from checkpoint: {}",
                        restoreCreateTable.getTablePath(),
                        restoreCreateTable.getSeaTunnelRowType());
                emitCreateTableEvent(restoreCreateTable, null, collector);
            }
        }
        List<CatalogTable> restoreTables = pendingRestoreTables;
        if (restoreTables.isEmpty()) {
            return;
        }
        pendingRestoreTables = Collections.emptyList();
        for (CatalogTable restoreTable : restoreTables) {
            log.info(
                    "Emit restored schema for table[{}]: {}",
                    restoreTable.getTablePath(),
                    restoreTable.getSeaTunnelRowType());
            collector.collect(new RestoreTableSchemaEvent(restoreTable));
        }
    }

    private static Map<String, SeaTunnelRowDebeziumDeserializationConverters>
            createTableRowConverters(
                    List<CatalogTable> tables,
                    MetadataConverter[] metadataConverters,
                    ZoneId serverTimeZone,
                    DebeziumDeserializationConverterFactory userDefinedConverterFactory) {
        Map<String, SeaTunnelRowDebeziumDeserializationConverters> tableRowConverters =
                new HashMap<>();
        if (tables.isEmpty()) {
            return tableRowConverters;
        }
        if (tables.size() > 1) {
            for (CatalogTable table : tables) {
                SeaTunnelRowDebeziumDeserializationConverters itemRowConverter =
                        new SeaTunnelRowDebeziumDeserializationConverters(
                                table.getSeaTunnelRowType(),
                                metadataConverters,
                                serverTimeZone,
                                userDefinedConverterFactory);
                tableRowConverters.put(table.getTablePath().toString(), itemRowConverter);
            }
            return tableRowConverters;
        }

        SeaTunnelRowDebeziumDeserializationConverters tableRowConverter =
                new SeaTunnelRowDebeziumDeserializationConverters(
                        tables.get(0).getSeaTunnelRowType(),
                        metadataConverters,
                        serverTimeZone,
                        userDefinedConverterFactory);
        tableRowConverters.put(DEFAULT_TABLE_NAME_KEY, tableRowConverter);
        return tableRowConverters;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Setter
    @Accessors(chain = true)
    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public static class Builder {
        private List<CatalogTable> tables;
        private MetadataConverter[] metadataConverters = new MetadataConverter[0];
        private ZoneId serverTimeZone = ZoneId.systemDefault();
        private DebeziumDeserializationConverterFactory userDefinedConverterFactory =
                DebeziumDeserializationConverterFactory.DEFAULT;
        private Map<TableId, Struct> tableIdTableChangeMap = new HashMap<>();
        private SchemaChangeResolver schemaChangeResolver;
        private SchemaChangeEventFilter schemaChangeEventFilter;

        /**
         * Enables table converter registration from CREATE TABLE binlog schema records.
         *
         * <p>The default remains disabled so existing jobs keep ignoring unknown binlog tables.
         */
        private boolean scanBinlogNewlyAddedTableEnabled;

        /**
         * Connector-specific converter used because Debezium table metadata does not contain a
         * SeaTunnel catalog table directly.
         */
        private TableChangeCatalogTableConverter tableChangeCatalogTableConverter;

        /** Whether two-part IDs in runtime CREATE records start with a catalog. */
        private boolean runtimeTableIdCatalogFirst;

        public SeaTunnelRowDebeziumDeserializeSchema build() {
            return new SeaTunnelRowDebeziumDeserializeSchema(
                    metadataConverters,
                    tables,
                    serverTimeZone,
                    userDefinedConverterFactory,
                    schemaChangeResolver,
                    schemaChangeEventFilter,
                    scanBinlogNewlyAddedTableEnabled,
                    tableChangeCatalogTableConverter,
                    runtimeTableIdCatalogFirst,
                    tableIdTableChangeMap);
        }
    }

    /**
     * Converts a Debezium table change into the SeaTunnel table metadata required by row
     * converters.
     */
    @FunctionalInterface
    public interface TableChangeCatalogTableConverter extends Serializable {

        /**
         * Converts one Debezium table change into one SeaTunnel catalog table.
         *
         * <p>The returned catalog table is used immediately to build runtime row converters.
         */
        CatalogTable convert(TableChanges.TableChange tableChange);
    }
}
