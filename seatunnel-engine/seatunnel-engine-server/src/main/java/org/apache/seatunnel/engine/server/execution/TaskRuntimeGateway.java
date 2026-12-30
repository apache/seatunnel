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

package org.apache.seatunnel.engine.server.execution;

import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import java.util.Map;

/** Services the owning Worker provides to tasks running outside its cluster member. */
public interface TaskRuntimeGateway {
    TaskExecutionContext createExecutionContext(
            Task task, TaskExecutionService tasks, TaskGroupLocation group, long executionId);

    /** Fence data writes before publishing a terminal context or beginning cancellation. */
    void finishExecution(TaskGroupLocation group, long executionId, boolean retainCallbacks);

    CounterStateStore<String> counters();

    boolean tryAcquireRestorePermit();

    void releaseRestorePermit();

    void runReaderSnapshot(Runnable snapshot);

    SeaTunnelMetricsContext loadMetrics(TaskLocation location);

    /** Observe local task cleanup only. The result's asynchronous delivery has its own deadline. */
    void watchCleanup(CompletableFuture<TaskExecutionState> completion);

    void reportTaskStatus(TaskExecutionState state);

    CompletableFuture<Object> reportTaskStatusAsync(TaskExecutionState state);

    /** A frozen terminal sample exceeds the endpoint limit even with all credits available. */
    final class TerminalMetricsTooLarge extends IllegalStateException {
        public TerminalMetricsTooLarge(int limit) {
            super("Terminal metrics exceed the " + limit + "-byte limit");
        }
    }

    void reportMetricsSnapshot(
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot,
            Map<TaskLocation, String> names,
            Map<TaskGroupLocation, Long> executions,
            TaskExecutionState terminal);

    void reportEvent(Event event);

    void closeChannel();
}
