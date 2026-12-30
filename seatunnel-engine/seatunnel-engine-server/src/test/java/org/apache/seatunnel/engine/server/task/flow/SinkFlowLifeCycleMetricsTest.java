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

package org.apache.seatunnel.engine.server.task.flow;

import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableAggregatedCommitInfo;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableCommitInfo;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSink;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableState;
import org.apache.seatunnel.api.sink.multitablesink.SinkIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

class SinkFlowLifeCycleMetricsTest {

    private static final TaskLocation TASK_LOCATION =
            new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 2L, 0);

    @Test
    void schemaFirstTableIdUsesResolvedSinkTableMetrics() throws Exception {
        TablePath sourceTable = TablePath.of(null, "PDC_SCHEMA", "CUSTOMER");
        TablePath sinkTable = TablePath.of("target_db", "CUSTOMER");
        MultiTableSink sink = Mockito.mock(MultiTableSink.class);
        Mockito.when(sink.getSinkTables()).thenReturn(Collections.singletonList(sinkTable));
        Mockito.when(sink.getSinkTableMapping())
                .thenReturn(Collections.singletonMap(sourceTable, sinkTable));
        SinkAction<
                        SeaTunnelRow,
                        MultiTableState,
                        MultiTableCommitInfo,
                        MultiTableAggregatedCommitInfo>
                action =
                        new SinkAction<>(
                                7L, "sink", sink, Collections.emptySet(), Collections.emptySet());
        SeaTunnelTask task = Mockito.mock(SeaTunnelTask.class);
        Mockito.when(task.isObservabilityEnabled()).thenReturn(true);
        SeaTunnelMetricsContext metrics = new SeaTunnelMetricsContext();
        SinkFlowLifeCycle<
                        SeaTunnelRow,
                        MultiTableCommitInfo,
                        MultiTableAggregatedCommitInfo,
                        MultiTableState>
                flow =
                        new SinkFlowLifeCycle<>(
                                action,
                                TASK_LOCATION,
                                0,
                                task,
                                null,
                                false,
                                new CompletableFuture<>(),
                                metrics);
        setWriter(flow, Mockito.mock(SinkWriter.class));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1});
        row.setTableId(sourceTable.getFullName());

        flow.received(new Record<>(row));

        Assertions.assertEquals(
                1L,
                metrics.counter(MetricNames.SINK_WRITE_COUNT + "#" + sinkTable.getFullName())
                        .getCount());
        Assertions.assertEquals(
                0L,
                metrics.counter(
                                MetricNames.SINK_WRITE_COUNT
                                        + "#"
                                        + TablePath.DEFAULT.getFullName())
                        .getCount());
    }

    @Test
    @SuppressWarnings("unchecked")
    void queuedWriteRechecksOriginatingTaskAfterRevocation() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean revoked = new AtomicBoolean();
        IllegalStateException denied = new IllegalStateException("execution revoked");
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        Mockito.when(context.getExecutionLease())
                .thenReturn(
                        () -> {
                            if (revoked.get()) {
                                throw denied;
                            }
                        });
        SeaTunnelTask task = Mockito.mock(SeaTunnelTask.class);
        Mockito.when(task.getExecutionContext()).thenReturn(context);

        SinkWriter<SeaTunnelRow, ?, ?> child =
                Mockito.mock(
                        SinkWriter.class,
                        Mockito.withSettings()
                                .extraInterfaces(
                                        org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter
                                                .class));
        Mockito.doAnswer(
                        call -> {
                            entered.countDown();
                            Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
                            return null;
                        })
                .when(child)
                .write(Mockito.any());
        TablePath table = TablePath.of("db", "orders");
        SinkIdentifier id = SinkIdentifier.of(table.getFullName(), 0);
        MultiTableSinkWriter writer =
                new MultiTableSinkWriter(
                        Map.of(id, child), 1, Map.of(id, Mockito.mock(SinkWriter.Context.class)));
        MultiTableSink sink = Mockito.mock(MultiTableSink.class);
        Mockito.when(sink.getSinkTables()).thenReturn(Collections.singletonList(table));
        Mockito.when(sink.createWriter(Mockito.any())).thenReturn(writer);
        SinkAction<
                        SeaTunnelRow,
                        MultiTableState,
                        MultiTableCommitInfo,
                        MultiTableAggregatedCommitInfo>
                action =
                        new SinkAction<>(
                                7L, "sink", sink, Collections.emptySet(), Collections.emptySet());
        SinkFlowLifeCycle<
                        SeaTunnelRow,
                        MultiTableCommitInfo,
                        MultiTableAggregatedCommitInfo,
                        MultiTableState>
                flow =
                        new SinkFlowLifeCycle<>(
                                action,
                                TASK_LOCATION,
                                0,
                                task,
                                null,
                                false,
                                new CompletableFuture<>(),
                                new SeaTunnelMetricsContext());
        try {
            flow.init();
            flow.restoreState(Collections.emptyList());
            for (int i = 0; i < 2; i++) {
                SeaTunnelRow row = new SeaTunnelRow(new Object[] {i});
                row.setTableId(table.getFullName());
                flow.received(new Record<>(row));
                if (i == 0) {
                    Assertions.assertTrue(entered.await(10, TimeUnit.SECONDS));
                }
            }
            revoked.set(true);
            release.countDown();
            IOException failure =
                    Assertions.assertThrows(IOException.class, () -> writer.prepareCommit(1L));
            Assertions.assertSame(denied, failure.getCause().getCause());
            Mockito.verify(child, Mockito.times(1)).write(Mockito.any());
        } finally {
            release.countDown();
            FlowLifeCycle next = Mockito.mock(FlowLifeCycle.class);
            Field cycles = SeaTunnelTask.class.getDeclaredField("allCycles");
            cycles.setAccessible(true);
            cycles.set(task, java.util.List.of(flow, next));
            Mockito.doCallRealMethod().when(task).close();
            IOException closeFailure = Assertions.assertThrows(IOException.class, task::close);
            Mockito.verify(next).close();
            Assertions.assertSame(denied, closeFailure.getCause().getCause());
        }
        Mockito.verify(child).close();
    }

    @Test
    void revokedDuringPrepareCannotStartAnExternalRollbackOrAcknowledgeTheBarrier()
            throws Exception {
        AtomicBoolean revoked = new AtomicBoolean();
        IllegalStateException denied = new IllegalStateException("execution revoked");
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        Mockito.when(context.getExecutionLease())
                .thenReturn(
                        () -> {
                            if (revoked.get()) {
                                throw denied;
                            }
                        });
        SeaTunnelTask task = Mockito.mock(SeaTunnelTask.class);
        Mockito.when(task.getExecutionContext()).thenReturn(context);
        MultiTableSink sink = Mockito.mock(MultiTableSink.class);
        SinkAction<
                        SeaTunnelRow,
                        MultiTableState,
                        MultiTableCommitInfo,
                        MultiTableAggregatedCommitInfo>
                action =
                        new SinkAction<>(
                                7L, "sink", sink, Collections.emptySet(), Collections.emptySet());
        var flow =
                new SinkFlowLifeCycle<>(
                        action,
                        TASK_LOCATION,
                        0,
                        task,
                        null,
                        false,
                        new CompletableFuture<>(),
                        new SeaTunnelMetricsContext());
        SinkWriter<?, ?, ?> writer = Mockito.mock(SinkWriter.class);
        setWriter(flow, writer);
        Barrier barrier = Mockito.mock(Barrier.class);
        Mockito.when(barrier.getId()).thenReturn(17L);
        Mockito.when(barrier.snapshot()).thenReturn(true);
        IllegalStateException failure = new IllegalStateException("prepare failed");
        Mockito.doAnswer(
                        call -> {
                            revoked.set(true);
                            throw failure;
                        })
                .when(writer)
                .prepareCommit(17L);

        Assertions.assertSame(
                failure,
                Assertions.assertThrows(
                        IllegalStateException.class, () -> flow.received(new Record<>(barrier))));
        Assertions.assertArrayEquals(new Throwable[] {denied}, failure.getSuppressed());
        Mockito.verify(writer, Mockito.never()).abortPrepare();
        Mockito.verify(task, Mockito.never()).ack(barrier);
    }

    private static void setWriter(SinkFlowLifeCycle<?, ?, ?, ?> flow, SinkWriter<?, ?, ?> writer)
            throws Exception {
        Field field = SinkFlowLifeCycle.class.getDeclaredField("writer");
        field.setAccessible(true);
        field.set(flow, writer);
    }
}
