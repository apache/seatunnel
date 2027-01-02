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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableCommentEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.handler.TableSchemaChangeEventDispatcher;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.translation.flink.schema.SchemaEvolutionControlMessage;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.execution.SuppressRestartsException;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.util.Collector;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Checkpointed table-keyed wrapper that evolves a {@link SeaTunnelTransform} alongside Flink
 * schema-evolution control and data records.
 *
 * <p>Each table maintains a paired pre-transform ({@code inputTable}) and post-transform ({@code
 * producedTable}) view on the local subtask. Subtask 0 snapshots {@code baselineTables} into union
 * operator state so every subtask restores the original pre-DDL baseline even when a resubmission
 * observes an already-mutated external catalog before buffered DDLs drain from {@code
 * SchemaOperator}. Per-table evolved schemas and applied producer sequences live in keyed {@link
 * ValueState} so they move with their table keys across rescaling.
 */
final class SchemaEvolutionTransformFunction
        extends TransformExecuteProcessor.LifecycleAwareTransformFunction
        implements FlatMapFunction<SeaTunnelRow, SeaTunnelRow>, CheckpointedFunction {

    private static final long serialVersionUID = 1L;
    private static final String TABLE_STATE_NAME = "transform-table-schema-progress";
    private static final String INITIAL_TABLES_STATE_NAME = "transform-initial-input-tables";
    private final Map<String, CatalogTable> startupInputTables = new LinkedHashMap<>();
    private transient ListState<CatalogTable> initialTablesState;
    private transient ValueState<TableSchemaState> tableState;
    private transient Map<String, CatalogTable> baselineTables;
    private transient Map<String, TableSchemaPair> activeTables;
    private transient Set<String> restoredTables;

    SchemaEvolutionTransformFunction(
            SeaTunnelTransform<SeaTunnelRow> transform, List<CatalogTable> initialInputTables) {
        super(transform);
        for (CatalogTable table : initialInputTables) {
            startupInputTables.put(table.getTablePath().toString(), table.copy());
        }
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        initialTablesState =
                context.getOperatorStateStore()
                        .getUnionListState(
                                new ListStateDescriptor<>(
                                        INITIAL_TABLES_STATE_NAME, CatalogTable.class));
        tableState =
                context.getKeyedStateStore()
                        .getState(
                                new ValueStateDescriptor<>(
                                        TABLE_STATE_NAME, TableSchemaState.class));
        baselineTables = new LinkedHashMap<>();
        if (context.isRestored()) {
            for (CatalogTable table : initialTablesState.get()) {
                if (table != null) {
                    String key = table.getTablePath().toString();
                    if (!baselineTables.containsKey(key)) {
                        baselineTables.put(key, table.copy());
                    }
                }
            }
        }
        for (Map.Entry<String, CatalogTable> entry : startupInputTables.entrySet()) {
            if (!baselineTables.containsKey(entry.getKey())) {
                baselineTables.put(entry.getKey(), entry.getValue().copy());
            }
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        // Clear every subtask's local partition; only subtask 0 writes the canonical baseline list
        // so union restore does not duplicate entries across subtasks.
        initialTablesState.clear();
        if (getRuntimeContext().getIndexOfThisSubtask() == 0) {
            for (CatalogTable table : baselineTables.values()) {
                initialTablesState.add(table.copy());
            }
        }
    }

    @Override
    public void open(Configuration parameters) {
        super.open(parameters);
        restoredTables = new HashSet<>();
        for (Map.Entry<String, CatalogTable> entry : baselineTables.entrySet()) {
            CatalogTable startupTable = startupInputTables.get(entry.getKey());
            CatalogTable baselineTable = entry.getValue();
            if (startupTable == null || !sameSchemaAndComment(baselineTable, startupTable)) {
                applySchemaChange(new RestoreTableSchemaEvent(baselineTable.copy()));
            }
        }
        activeTables = new LinkedHashMap<>();
        for (Map.Entry<String, CatalogTable> entry : baselineTables.entrySet()) {
            String key = entry.getKey();
            CatalogTable baselineInput = entry.getValue().copy();
            CatalogTable initialProduced = findProducedTable(key, null);
            activeTables.put(
                    key,
                    new TableSchemaPair(
                            baselineInput,
                            initialProduced != null ? initialProduced.copy() : null));
        }
    }

    @Override
    public void flatMap(SeaTunnelRow row, Collector<SeaTunnelRow> collector) throws Exception {
        boolean isBroadcast = SchemaEvolutionControlMessage.isSchemaBroadcast(row);
        SchemaChangeEvent event =
                isBroadcast ? SchemaEvolutionControlMessage.schemaChangeEvent(row) : null;
        String table = isBroadcast ? event.tablePath().toString() : row.getTableId();
        TableSchemaState state = tableState.value();

        if (table != null && restoredTables.add(table)) {
            TableSchemaPair currentPair = activeTables.get(table);
            CatalogTable liveInput = currentPair != null ? currentPair.inputTable : null;
            if (state != null
                    && state.latestInputTable != null
                    && (liveInput == null
                            || !sameSchemaAndComment(state.latestInputTable, liveInput))) {
                CatalogTable restoredInput = state.latestInputTable.copy();
                SchemaChangeEvent restoreResult =
                        applySchemaChange(new RestoreTableSchemaEvent(restoredInput.copy()));
                CatalogTable refreshedProduced =
                        findProducedTable(
                                table, restoreResult != null ? restoreResult.tablePath() : null);
                CatalogTable restoredProduced =
                        refreshedProduced != null
                                ? refreshedProduced.copy()
                                : (restoreResult != null && restoreResult.getChangeAfter() != null
                                        ? restoreResult.getChangeAfter().copy()
                                        : (currentPair != null ? currentPair.producedTable : null));
                activeTables.put(table, new TableSchemaPair(restoredInput, restoredProduced));
            }
        }

        if (isBroadcast) {
            if (SchemaEvolutionControlMessage.isFilteredSchemaChange(row)) {
                collector.collect(row);
                return;
            }
            String id = SchemaEvolutionControlMessage.schemaChangeId(row);
            String producer = SchemaEvolutionControlMessage.schemaChangeProducerId(id);
            long sequence = SchemaEvolutionControlMessage.schemaChangeSequence(id);
            if (producer == null || sequence <= 0) {
                throw new IllegalArgumentException("Invalid schema change id: " + id);
            }
            if (state != null && sequence <= state.appliedSequences.getOrDefault(producer, 0L)) {
                return;
            }

            TableSchemaPair prePair = activeTables.get(table);
            CatalogTable preInput = prePair != null ? prePair.inputTable : null;
            CatalogTable preProduced = prePair != null ? prePair.producedTable : null;
            CatalogTable upstreamAfter =
                    event.getChangeAfter() != null ? event.getChangeAfter().copy() : null;

            if (upstreamAfter != null && !(event instanceof RestoreTableSchemaEvent)) {
                CatalogTable locallyDerivedInput = null;
                if (preInput != null) {
                    try {
                        locallyDerivedInput =
                                deriveTableAfter(preInput, event, preInput.getTableId());
                    } catch (SeaTunnelRuntimeException
                            | IllegalArgumentException
                            | UnsupportedOperationException ignored) {
                        // Upstream provided an authoritative post-change catalog; fall back to
                        // explicit catalog handoff when local replay does not match preInput.
                    }
                }
                if (locallyDerivedInput == null
                        || !locallyDerivedInput
                                .getTableSchema()
                                .equals(upstreamAfter.getTableSchema())) {
                    // Hand upstream's actual produced column order to chained transforms while
                    // preserving every sibling table's live schema on this subtask.
                    List<CatalogTable> handoffTables = new ArrayList<>(activeTables.size());
                    for (Map.Entry<String, TableSchemaPair> entry : activeTables.entrySet()) {
                        if (entry.getKey().equals(table)) {
                            handoffTables.add(upstreamAfter.copy());
                        } else {
                            handoffTables.add(entry.getValue().inputTable.copy());
                        }
                    }
                    transform.setInputCatalogTables(handoffTables);
                }
            }

            CatalogTable transformProducedBefore = findProducedTable(table, null);
            SchemaChangeEvent mappedEvent = applySchemaChange(event);
            CatalogTable committedInput = upstreamAfter;
            if (committedInput == null && preInput != null) {
                try {
                    committedInput = deriveTableAfter(preInput, event, preInput.getTableId());
                } catch (SeaTunnelRuntimeException
                        | IllegalArgumentException
                        | UnsupportedOperationException e) {
                    throw new SuppressRestartsException(
                            new IllegalStateException(
                                    "Failed to derive post-change input schema for table "
                                            + table
                                            + " from "
                                            + preInput.getTableSchema(),
                                    e));
                }
            }

            CatalogTable committedProduced = preProduced;
            if (mappedEvent != null) {
                committedProduced =
                        resolveProducedAfter(
                                table, preProduced, transformProducedBefore, mappedEvent);
                if (committedProduced != null) {
                    mappedEvent.setChangeAfter(committedProduced.copy());
                }
            }

            if (state == null) {
                state = new TableSchemaState();
            }
            if (committedInput != null) {
                state.latestInputTable = committedInput.copy();
                activeTables.put(
                        table,
                        new TableSchemaPair(
                                committedInput.copy(),
                                committedProduced != null ? committedProduced.copy() : null));
            }
            state.appliedSequences.put(producer, sequence);
            tableState.update(state);
            collector.collect(
                    SchemaEvolutionControlMessage.transformedSchemaChangeRow(row, mappedEvent));
            return;
        }

        if (state == null && table != null) {
            TableSchemaPair currentPair = activeTables.get(table);
            if (currentPair != null) {
                state = new TableSchemaState();
                state.latestInputTable = currentPair.inputTable.copy();
                tableState.update(state);
            }
        }

        if (transform instanceof SeaTunnelFlatMapTransform) {
            List<SeaTunnelRow> rows =
                    ((SeaTunnelFlatMapTransform<SeaTunnelRow>) transform).flatMap(row);
            if (rows != null && !rows.isEmpty()) {
                for (SeaTunnelRow outputRow : rows) {
                    if (outputRow == null) {
                        continue;
                    }
                    emitDataRow(row, outputRow, table, collector);
                }
            }
            return;
        }

        SeaTunnelRow outputRow = ((SeaTunnelMapTransform<SeaTunnelRow>) transform).map(row);
        if (outputRow != null) {
            emitDataRow(row, outputRow, table, collector);
        }
    }

    private static void emitDataRow(
            SeaTunnelRow sourceRow,
            SeaTunnelRow outputRow,
            String sourceTableId,
            Collector<SeaTunnelRow> collector) {
        if ((outputRow.getTableId() == null || outputRow.getTableId().isEmpty())
                && sourceTableId != null
                && !sourceTableId.isEmpty()) {
            outputRow.setTableId(sourceTableId);
        }
        SchemaEvolutionControlMessage.copyRequiredSchemaChange(sourceRow, outputRow);
        collector.collect(outputRow);
    }

    private SchemaChangeEvent applySchemaChange(SchemaChangeEvent event) {
        try {
            return transform.mapSchemaChangeEvent(event);
        } catch (SeaTunnelRuntimeException
                | IllegalArgumentException
                | UnsupportedOperationException e) {
            throw new SuppressRestartsException(e);
        }
    }

    private CatalogTable resolveProducedAfter(
            String inputTableKey,
            CatalogTable preProduced,
            CatalogTable transformProducedBefore,
            SchemaChangeEvent mappedEvent) {
        CatalogTable transformProducedAfter =
                findProducedTable(inputTableKey, mappedEvent.tablePath());
        if (mappedEvent instanceof RestoreTableSchemaEvent) {
            if (transformProducedAfter != null) {
                return transformProducedAfter.copy();
            }
            return mappedEvent.getChangeAfter().copy();
        }
        boolean transformRefreshedProduced =
                transformProducedAfter != null
                        && (transformProducedBefore == null
                                || !sameSchemaAndComment(
                                        transformProducedAfter, transformProducedBefore));
        if (transformRefreshedProduced) {
            return transformProducedAfter.copy();
        }
        if (preProduced != null) {
            try {
                TableIdentifier targetTableId =
                        mappedEvent.tableIdentifier() != null
                                ? mappedEvent.tableIdentifier()
                                : preProduced.getTableId();
                return deriveTableAfter(preProduced, mappedEvent, targetTableId);
            } catch (SeaTunnelRuntimeException
                    | IllegalArgumentException
                    | UnsupportedOperationException e) {
                if (mappedEvent.getChangeAfter() != null) {
                    return mappedEvent.getChangeAfter().copy();
                }
                throw new SuppressRestartsException(
                        new IllegalStateException(
                                "Failed to derive post-transform schema for table "
                                        + inputTableKey
                                        + " from "
                                        + preProduced.getTableSchema(),
                                e));
            }
        }
        if (mappedEvent.getChangeAfter() != null) {
            return mappedEvent.getChangeAfter().copy();
        }
        return transformProducedAfter != null ? transformProducedAfter.copy() : null;
    }

    private CatalogTable findProducedTable(String inputTableKey, TablePath targetProducedPath) {
        List<CatalogTable> producedTables = transform.getProducedCatalogTables();
        if (producedTables == null || producedTables.isEmpty()) {
            return null;
        }
        int index = 0;
        for (String key : baselineTables.keySet()) {
            if (key.equals(inputTableKey)) {
                if (index < producedTables.size()) {
                    CatalogTable indexed = producedTables.get(index);
                    if (indexed != null
                            && (targetProducedPath == null
                                    || indexed.getTablePath().equals(targetProducedPath))) {
                        return indexed;
                    }
                }
                break;
            }
            index++;
        }
        if (targetProducedPath != null) {
            for (CatalogTable producedTable : producedTables) {
                if (producedTable != null
                        && producedTable.getTablePath().equals(targetProducedPath)) {
                    return producedTable;
                }
            }
        }
        return null;
    }

    private static CatalogTable deriveTableAfter(
            CatalogTable base, SchemaChangeEvent event, TableIdentifier targetTableId) {
        TableSchema nextSchema =
                new TableSchemaChangeEventDispatcher().reset(base.getTableSchema()).apply(event);
        String nextComment =
                event instanceof AlterTableCommentEvent
                        ? ((AlterTableCommentEvent) event).getNewComment()
                        : base.getComment();
        return CatalogTable.of(
                targetTableId,
                nextSchema,
                base.getOptions(),
                base.getPartitionKeys(),
                nextComment,
                targetTableId.getCatalogName(),
                base.getMetadataSchema());
    }

    private static boolean sameSchemaAndComment(CatalogTable left, CatalogTable right) {
        return left.getTableSchema().equals(right.getTableSchema())
                && Objects.equals(left.getComment(), right.getComment());
    }

    static final class TableKeySelector implements KeySelector<SeaTunnelRow, String> {
        private static final long serialVersionUID = 1L;

        @Override
        public String getKey(SeaTunnelRow row) {
            if (SchemaEvolutionControlMessage.isSchemaBroadcast(row)) {
                return SchemaEvolutionControlMessage.schemaChangeEvent(row).tablePath().toString();
            }
            String tableId = row.getTableId();
            if (tableId == null || tableId.isEmpty()) {
                throw new IllegalArgumentException(
                        "Schema evolution requires every data row to carry a table identifier");
            }
            return tableId;
        }
    }

    private static final class TableSchemaPair {
        private final CatalogTable inputTable;
        private final CatalogTable producedTable;

        private TableSchemaPair(CatalogTable inputTable, CatalogTable producedTable) {
            this.inputTable = inputTable;
            this.producedTable = producedTable;
        }
    }

    @Getter
    @Setter
    public static class TableSchemaState implements Serializable {
        private static final long serialVersionUID = 1L;

        private Map<String, Long> appliedSequences = new HashMap<>();
        private CatalogTable latestInputTable;
    }
}
