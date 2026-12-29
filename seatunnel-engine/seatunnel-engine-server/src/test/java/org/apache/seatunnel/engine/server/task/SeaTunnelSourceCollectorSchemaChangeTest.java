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
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.MultipleRowType;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.core.starter.flowcontrol.FlowControlStrategy;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.flow.OneInputFlowLifeCycle;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeaTunnelSourceCollectorSchemaChangeTest {

    @Test
    void shouldIsolateRestoredSchemaAcrossBranches() throws IOException {
        CatalogTable table = restoreTable("name");
        RestoreTableSchemaEvent event = new RestoreTableSchemaEvent(table);
        event.setJobId("job");
        event.setStatement("restore");
        event.setSourceDialectName("mysql");
        OneInputFlowLifeCycle<Record<?>> mapper = Mockito.mock(OneInputFlowLifeCycle.class);
        OneInputFlowLifeCycle<Record<?>> split = Mockito.mock(OneInputFlowLifeCycle.class);
        AtomicReference<RestoreTableSchemaEvent> observed = new AtomicReference<>();
        Mockito.doAnswer(
                        invocation -> {
                            Record<?> record = invocation.getArgument(0);
                            ((RestoreTableSchemaEvent) record.getData())
                                    .setChangeAfter(restoreTable("full_name"));
                            return null;
                        })
                .when(mapper)
                .received(Mockito.any());
        Mockito.doAnswer(
                        invocation -> {
                            Record<?> record = invocation.getArgument(0);
                            observed.set((RestoreTableSchemaEvent) record.getData());
                            return null;
                        })
                .when(split)
                .received(Mockito.any());
        SeaTunnelSourceCollector<Object> collector =
                new SeaTunnelSourceCollector<>(
                        new Object(),
                        Arrays.asList(mapper, split),
                        metricsContext(),
                        FlowControlStrategy.builder().build(),
                        table.getTableSchema().toPhysicalRowDataType(),
                        Collections.singletonList(event.tablePath()),
                        sourceTask(),
                        new EngineConfig());

        collector.sendRecordToNext(new Record<>(event));

        verify(mapper).received(Mockito.any());
        verify(split).received(Mockito.any());
        RestoreTableSchemaEvent restored = observed.get();
        Assertions.assertNotSame(event, restored);
        Assertions.assertSame(table, event.getRestoredTable());
        Assertions.assertArrayEquals(
                new String[] {"last_name", "name", "first_name"},
                restored.getRestoredTable()
                        .getTableSchema()
                        .toPhysicalRowDataType()
                        .getFieldNames());
        Assertions.assertEquals(event.getJobId(), restored.getJobId());
        Assertions.assertEquals(event.getStatement(), restored.getStatement());
        Assertions.assertEquals(event.getSourceDialectName(), restored.getSourceDialectName());
    }

    private static CatalogTable restoreTable(String middle) {
        TableSchema.Builder schema = TableSchema.builder();
        for (String name : new String[] {"last_name", middle, "first_name"}) {
            schema.column(
                    PhysicalColumn.of(name, BasicType.STRING_TYPE, (Long) null, true, null, null));
        }
        return CatalogTable.of(
                TableIdentifier.of("test", "db", "people"),
                schema.build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }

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
