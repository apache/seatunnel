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

import org.apache.commons.collections.CollectionUtils;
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

final class SchemaEvolutionTransformFunction
        extends TransformExecuteProcessor.LifecycleAwareTransformFunction
        implements FlatMapFunction<SeaTunnelRow, SeaTunnelRow>, CheckpointedFunction {

    private static final long serialVersionUID = 1L;
    private static final String TABLE_STATE_NAME = "transform-table-schema-progress";
    private static final String INITIAL_TABLES_STATE_NAME = "transform-initial-input-tables";

    private final Map<String, CatalogTable> initialTables = new LinkedHashMap<>();
    private transient ListState<CatalogTable> initialTablesState;
    private transient Map<String, CatalogTable> baselineTables;
    private transient Map<String, CatalogTable> currentInputTables;
    private transient ValueState<TableSchemaState> tableState;
    private transient Set<String> restoredTables;

    SchemaEvolutionTransformFunction(
            SeaTunnelTransform<SeaTunnelRow> transform, List<CatalogTable> initialInputTables) {
        super(transform);
        for (CatalogTable table : initialInputTables) {
            initialTables.put(table.getTablePath().toString(), table.copy());
        }
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        initialTablesState =
                context.getOperatorStateStore()
                        .getUnionListState(
                                new ListStateDescriptor<>(
                                        INITIAL_TABLES_STATE_NAME, CatalogTable.class));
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
        for (Map.Entry<String, CatalogTable> entry : initialTables.entrySet()) {
            if (!baselineTables.containsKey(entry.getKey())) {
                baselineTables.put(entry.getKey(), entry.getValue().copy());
            }
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        if (initialTablesState == null) {
            return;
        }
        initialTablesState.clear();
        if (getRuntimeContext().getIndexOfThisSubtask() == 0 && baselineTables != null) {
            for (CatalogTable table : baselineTables.values()) {
                initialTablesState.add(table.copy());
            }
        }
    }

    @Override
    public void open(Configuration parameters) {
        super.open(parameters);
        tableState =
                getRuntimeContext()
                        .getState(
                                new ValueStateDescriptor<>(
                                        TABLE_STATE_NAME, TableSchemaState.class));
        restoredTables = new HashSet<>();
        if (baselineTables == null) {
            baselineTables = new LinkedHashMap<>();
            for (Map.Entry<String, CatalogTable> entry : initialTables.entrySet()) {
                baselineTables.put(entry.getKey(), entry.getValue().copy());
            }
        }
        currentInputTables = new LinkedHashMap<>();
        for (Map.Entry<String, CatalogTable> entry : initialTables.entrySet()) {
            currentInputTables.put(entry.getKey(), entry.getValue().copy());
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public void flatMap(SeaTunnelRow row, Collector<SeaTunnelRow> collector) throws Exception {
        boolean isBroadcast = SchemaEvolutionControlMessage.isSchemaBroadcast(row);
        String table =
                isBroadcast
                        ? SchemaEvolutionControlMessage.schemaChangeEvent(row)
                                .tablePath()
                                .toString()
                        : row.getTableId();
        TableSchemaState state = tableState.value();
        if (table != null && restoredTables.add(table)) {
            CatalogTable committedTable =
                    state != null && state.latestInputTable != null
                            ? state.latestInputTable
                            : baselineTables.get(table);
            CatalogTable liveTable = currentInputTables.get(table);
            if (committedTable != null
                    && ((state != null && state.latestInputTable != null)
                            || liveTable == null
                            || !committedTable.getTableSchema().equals(liveTable.getTableSchema())
                            || !Objects.equals(
                                    committedTable.getComment(), liveTable.getComment()))) {
                CatalogTable restoredCopy = committedTable.copy();
                currentInputTables.put(table, restoredCopy);
                applySchemaChange(new RestoreTableSchemaEvent(restoredCopy.copy()));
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
            SchemaChangeEvent event = SchemaEvolutionControlMessage.schemaChangeEvent(row);
            CatalogTable preInput = currentInputTables.get(table);
            CatalogTable upstreamAfter =
                    event.getChangeAfter() != null ? event.getChangeAfter().copy() : null;
            CatalogTable derivedAfter = deriveInputAfter(preInput, event);
            if (upstreamAfter != null
                    && !(event instanceof RestoreTableSchemaEvent)
                    && (derivedAfter == null
                            || !derivedAfter
                                    .getTableSchema()
                                    .equals(upstreamAfter.getTableSchema()))) {
                // Hand upstream's actual produced column order to chained transforms before
                // mapping.
                Map<String, CatalogTable> handoffTables = new LinkedHashMap<>(currentInputTables);
                handoffTables.put(table, upstreamAfter.copy());
                transform.setInputCatalogTables(new ArrayList<>(handoffTables.values()));
            }
            SchemaChangeEvent mappedEvent = applySchemaChange(event);
            CatalogTable committedInput = upstreamAfter != null ? upstreamAfter : derivedAfter;
            if (state == null) {
                state = new TableSchemaState();
            }
            if (committedInput != null) {
                state.latestInputTable = committedInput.copy();
                currentInputTables.put(table, committedInput.copy());
            }
            if (mappedEvent != null) {
                List<CatalogTable> producedTables = transform.getProducedCatalogTables();
                if (CollectionUtils.isNotEmpty(producedTables)) {
                    for (CatalogTable producedTable : producedTables) {
                        if (producedTable != null
                                && producedTable.getTablePath().equals(mappedEvent.tablePath())) {
                            mappedEvent.setChangeAfter(producedTable.copy());
                            break;
                        }
                    }
                }
            }
            state.appliedSequences.put(producer, sequence);
            tableState.update(state);
            collector.collect(
                    SchemaEvolutionControlMessage.transformedSchemaChangeRow(row, mappedEvent));
            return;
        }

        if (state == null && table != null) {
            CatalogTable initialTable = currentInputTables.get(table);
            if (initialTable != null) {
                state = new TableSchemaState();
                state.latestInputTable = initialTable.copy();
                tableState.update(state);
            }
        }

        if (transform instanceof SeaTunnelFlatMapTransform) {
            List<SeaTunnelRow> rows =
                    ((SeaTunnelFlatMapTransform<SeaTunnelRow>) transform).flatMap(row);
            if (CollectionUtils.isNotEmpty(rows)) {
                for (SeaTunnelRow outputRow : rows) {
                    if (outputRow == null) {
                        continue;
                    }
                    if ((outputRow.getTableId() == null || outputRow.getTableId().isEmpty())
                            && table != null
                            && !table.isEmpty()) {
                        outputRow.setTableId(table);
                    }
                    SchemaEvolutionControlMessage.copyRequiredSchemaChange(row, outputRow);
                    collector.collect(outputRow);
                }
            }
            return;
        }

        SeaTunnelRow outputRow = ((SeaTunnelMapTransform<SeaTunnelRow>) transform).map(row);
        if (outputRow != null) {
            if ((outputRow.getTableId() == null || outputRow.getTableId().isEmpty())
                    && table != null
                    && !table.isEmpty()) {
                outputRow.setTableId(table);
            }
            SchemaEvolutionControlMessage.copyRequiredSchemaChange(row, outputRow);
            collector.collect(outputRow);
        }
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

    private CatalogTable deriveInputAfter(CatalogTable base, SchemaChangeEvent event) {
        if (base == null) {
            return null;
        }
        try {
            TableSchema nextSchema =
                    new TableSchemaChangeEventDispatcher()
                            .reset(base.getTableSchema())
                            .apply(event);
            String nextComment =
                    event instanceof AlterTableCommentEvent
                            ? ((AlterTableCommentEvent) event).getNewComment()
                            : base.getComment();
            return CatalogTable.of(
                    base.getTableId(),
                    nextSchema,
                    base.getOptions(),
                    base.getPartitionKeys(),
                    nextComment,
                    base.getTableId().getCatalogName(),
                    base.getMetadataSchema());
        } catch (RuntimeException ignored) {
            return null;
        }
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

    @Getter
    @Setter
    public static class TableSchemaState implements Serializable {
        private static final long serialVersionUID = 1L;
        private Map<String, Long> appliedSequences = new HashMap<>();
        private CatalogTable latestInputTable;
    }
}
