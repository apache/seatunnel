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

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.Collector;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.actions.TransformChainAction;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.error.DefaultErrorSinkWriter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

/** Verifies the runtime's best-effort transform cleanup contract. */
class TransformFlowLifeCycleCloseTest {

    @Test
    @SuppressWarnings({"rawtypes", "unchecked"})
    void processCounterFailureReleasesTheTransformErrorSink() throws Exception {
        IllegalStateException failure = new IllegalStateException("counter unavailable");
        CounterStateStore<String> counters = Mockito.mock(CounterStateStore.class);
        Mockito.when(counters.initializeIfAbsent(Mockito.anyString(), Mockito.anyLong()))
                .thenThrow(failure);
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        Mockito.when(context.isIsolatedProcess()).thenReturn(true);
        Mockito.when(context.getExecutionLease()).thenReturn(() -> {});
        Mockito.when(context.errorCounters()).thenReturn(counters);
        SeaTunnelTask task = Mockito.mock(SeaTunnelTask.class);
        Mockito.when(task.getExecutionContext()).thenReturn(context);
        Mockito.when(task.getTaskLocation())
                .thenReturn(new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 2L, 0));
        Mockito.when(task.getMetricsContext()).thenReturn(new SeaTunnelMetricsContext());
        Mockito.when(task.getEnvOptions())
                .thenReturn(
                        Map.of(
                                "transform_error_handler",
                                Map.of("mode", "ROUTE", "sink", Map.of("plugin_name", "test"))));
        SeaTunnelTransform<SeaTunnelRow> transform = Mockito.mock(SeaTunnelTransform.class);
        TransformChainAction<SeaTunnelRow> action =
                new TransformChainAction<>(
                        1L,
                        "route",
                        Collections.emptySet(),
                        Collections.emptySet(),
                        Collections.singletonList(transform));
        TransformFlowLifeCycle<SeaTunnelRow> flow =
                new TransformFlowLifeCycle<>(
                        action, task, Mockito.mock(Collector.class), new CompletableFuture<>());
        try (MockedConstruction<DefaultErrorSinkWriter> routes =
                Mockito.mockConstruction(DefaultErrorSinkWriter.class)) {
            Assertions.assertSame(
                    failure, Assertions.assertThrows(IllegalStateException.class, flow::open));
            flow.close();
            Assertions.assertEquals(1, routes.constructed().size());
            Mockito.verify(routes.constructed().get(0)).close();
        }
    }

    @Test
    void closeLogsTransformFailureAndContinuesCleanup() throws Exception {
        SeaTunnelTransform<SeaTunnelRow> failingTransform = Mockito.mock(SeaTunnelTransform.class);
        SeaTunnelTransform<SeaTunnelRow> followingTransform =
                Mockito.mock(SeaTunnelTransform.class);
        Mockito.when(failingTransform.getPluginName()).thenReturn("failing");
        Mockito.doThrow(new RuntimeException("close failed")).when(failingTransform).close();

        TransformChainAction<SeaTunnelRow> action =
                new TransformChainAction<>(
                        1L,
                        "close-test",
                        Collections.emptySet(),
                        Collections.emptySet(),
                        Arrays.asList(failingTransform, followingTransform));
        Collector<org.apache.seatunnel.api.table.type.Record<?>> collector =
                Mockito.mock(Collector.class);
        TransformFlowLifeCycle<SeaTunnelRow> flow =
                new TransformFlowLifeCycle<>(
                        action,
                        Mockito.mock(SeaTunnelTask.class),
                        collector,
                        new CompletableFuture<>());

        Assertions.assertDoesNotThrow(flow::close);
        Mockito.verify(failingTransform).close();
        Mockito.verify(followingTransform).close();
    }
}
