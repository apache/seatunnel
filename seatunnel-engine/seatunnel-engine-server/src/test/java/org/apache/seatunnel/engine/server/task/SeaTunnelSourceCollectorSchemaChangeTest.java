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

package org.apache.seatunnel.engine.server.task;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.CreateTableEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.MultipleRowType;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.core.starter.flowcontrol.FlowControlStrategy;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.flow.OneInputFlowLifeCycle;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Collections;

import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeaTunnelSourceCollectorSchemaChangeTest {

    @Test
    void shouldIgnoreSchemaChangeForUnknownTableInMultipleRowType() throws IOException {
        TablePath knownTable = TablePath.of("test_db", "known_table");
        TablePath unknownTable = TablePath.of("test_db", "unknown_table");
        SeaTunnelRowType knownRowType =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE});
        MultipleRowType multipleRowType =
                new MultipleRowType(
                        new String[] {knownTable.toString()},
                        new SeaTunnelRowType[] {knownRowType});

        OneInputFlowLifeCycle<Record<?>> output = Mockito.mock(OneInputFlowLifeCycle.class);
        SeaTunnelSourceCollector<Object> collector =
                new SeaTunnelSourceCollector<>(
                        new Object(),
                        Collections.singletonList(output),
                        metricsContext(),
                        FlowControlStrategy.builder().build(),
                        multipleRowType,
                        Collections.singletonList(knownTable),
                        sourceTask(),
                        new EngineConfig());

        collector.collect(
                AlterTableChangeColumnEvent.change(
                        TableIdentifier.of("", unknownTable),
                        "old_name",
                        PhysicalColumn.of(
                                "new_name", BasicType.STRING_TYPE, (Long) null, true, null, null)));

        verify(output, never()).received(Mockito.any());
    }

    /**
     * Verifies a runtime create-table event seeds its row type before the first data row is
     * forwarded to the downstream flow.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldRegisterRuntimeTableWithoutLosingStartupRowType(boolean startsWithMultipleRowType)
            throws IOException {
        TablePath knownTable = TablePath.of("test_db", "known_table");
        TablePath newlyAddedTable = TablePath.of("test_db", "new_table");
        SeaTunnelRowType knownRowType =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE});
        MultipleRowType multipleRowType =
                new MultipleRowType(
                        new String[] {knownTable.toString()},
                        new SeaTunnelRowType[] {knownRowType});

        OneInputFlowLifeCycle<Record<?>> output = Mockito.mock(OneInputFlowLifeCycle.class);
        SeaTunnelSourceCollector<Object> collector =
                new SeaTunnelSourceCollector<>(
                        new Object(),
                        Collections.singletonList(output),
                        metricsContext(),
                        FlowControlStrategy.builder().build(),
                        startsWithMultipleRowType ? multipleRowType : knownRowType,
                        Collections.singletonList(knownTable),
                        sourceTask(),
                        new EngineConfig());
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("", newlyAddedTable),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "id",
                                                BasicType.INT_TYPE,
                                                (Long) null,
                                                true,
                                                null,
                                                null))
                                .column(
                                        PhysicalColumn.of(
                                                "label",
                                                BasicType.STRING_TYPE,
                                                (Long) null,
                                                true,
                                                null,
                                                null))
                                .build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        null);

        CreateTableEvent create = new CreateTableEvent(catalogTable.getTableId(), catalogTable);
        collector.collect(create);
        SeaTunnelRow runtimeRow = new SeaTunnelRow(new Object[] {1, "runtime"});
        runtimeRow.setTableId(newlyAddedTable.toString());
        collector.collect(runtimeRow);
        SeaTunnelRow startupRow = new SeaTunnelRow(new Object[] {2});
        startupRow.setTableId(knownTable.toString());
        collector.collect(startupRow);

        InOrder order = Mockito.inOrder(output);
        order.verify(output).received(Mockito.argThat(record -> record.getData() == create));
        order.verify(output).received(Mockito.argThat(record -> record.getData() == runtimeRow));
        order.verify(output).received(Mockito.argThat(record -> record.getData() == startupRow));
        order.verifyNoMoreInteractions();
    }

    private static SeaTunnelTask sourceTask() {
        SeaTunnelTask sourceTask = Mockito.mock(SeaTunnelTask.class);
        when(sourceTask.getTaskLocation())
                .thenReturn(new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 1L, 0));
        return sourceTask;
    }

    private static MetricsContext metricsContext() {
        MetricsContext metricsContext = Mockito.mock(MetricsContext.class);
        when(metricsContext.counter(Mockito.anyString())).thenReturn(Mockito.mock(Counter.class));
        when(metricsContext.meter(Mockito.anyString())).thenReturn(Mockito.mock(Meter.class));
        return metricsContext;
    }
}
