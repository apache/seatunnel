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
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.execution.SuppressRestartsException;
import org.apache.flink.util.Collector;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class SchemaEvolutionTransformFunction
        extends TransformExecuteProcessor.LifecycleAwareTransformFunction
        implements FlatMapFunction<SeaTunnelRow, SeaTunnelRow> {

    private static final long serialVersionUID = 1L;
    private static final String TABLE_STATE_NAME = "transform-table-schema-progress";

    private final Map<String, CatalogTable> initialTables = new HashMap<>();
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
    public void open(Configuration parameters) {
        super.open(parameters);
        tableState =
                getRuntimeContext()
                        .getState(
                                new ValueStateDescriptor<>(
                                        TABLE_STATE_NAME, TableSchemaState.class));
        restoredTables = new HashSet<>();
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
        if (restoredTables.add(table) && state != null && state.latestInputTable != null) {
            applySchemaChange(new RestoreTableSchemaEvent(state.latestInputTable.copy()));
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
            CatalogTable inputAfter =
                    event.getChangeAfter() != null ? event.getChangeAfter().copy() : null;
            SchemaChangeEvent mappedEvent = applySchemaChange(event);
            if (state == null) {
                state = new TableSchemaState();
            }
            if (inputAfter == null) {
                inputAfter = deriveInputAfter(table, state, event);
            }
            if (inputAfter != null) {
                state.latestInputTable = inputAfter;
            }
            state.appliedSequences.put(producer, sequence);
            tableState.update(state);
            collector.collect(
                    SchemaEvolutionControlMessage.transformedSchemaChangeRow(row, mappedEvent));
            return;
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

    private CatalogTable deriveInputAfter(
            String table, TableSchemaState state, SchemaChangeEvent event) {
        CatalogTable base =
                state.latestInputTable != null ? state.latestInputTable : initialTables.get(table);
        if (base == null) {
            return null;
        }
        TableSchema nextSchema =
                new TableSchemaChangeEventDispatcher().reset(base.getTableSchema()).apply(event);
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
