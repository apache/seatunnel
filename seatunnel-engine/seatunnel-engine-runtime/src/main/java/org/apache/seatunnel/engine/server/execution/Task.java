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

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.engine.cluster.metrics.ClusterMetricCollector;
import org.apache.seatunnel.engine.core.checkpoint.InternalCheckpointListener;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.Stateful;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import lombok.NonNull;

import java.io.IOException;
import java.io.Serializable;
import java.util.List;

/**
 * A deployable unit of worker execution. The worker installs its execution context and drives the
 * task through initialization, repeated calls and cleanup. Implementations may also participate in
 * checkpointing.
 */
public interface Task extends InternalCheckpointListener, Stateful, Serializable {

    /** Initializes task-local resources before the first execution call. */
    default void init() throws Exception {}

    /**
     * Performs one execution step. The returned progress state tells the worker whether the task
     * should run again or has finished.
     */
    @NonNull ProgressState call() throws Exception;

    /** Returns the task ID used for routing within the deployed group. */
    @NonNull Long getTaskID();

    /** Returns whether this task can run on a worker thread shared with other tasks. */
    default boolean isThreadsShare() {
        return false;
    }

    /** Request cancellation of external blocking resources owned by this task. */
    default void cancel() {}

    /** Releases resources acquired for this execution attempt. */
    default void close() throws IOException {}

    /** Installs the worker services and location for this execution attempt. */
    default void setTaskExecutionContext(TaskExecutionContext taskExecutionContext) {}

    /** Returns the context installed by the worker, or null for tasks that do not retain it. */
    default TaskExecutionContext getExecutionContext() {
        return null;
    }

    /**
     * Delivers a coordinator barrier to the task. Implementations that participate in checkpoints
     * propagate it along the task's data path.
     */
    default void triggerBarrier(Barrier barrier) throws Exception {}

    /** {@inheritDoc} The default implementation has no task-local state to restore. */
    @Override
    default void restoreState(List<ActionSubtaskState> actionStateList) throws Exception {}

    /** Returns this task's metrics context, or null if the task does not expose one. */
    default MetricsContext getMetricsContext() {
        return null;
    }

    /** Emits this task's metrics with the engine-provided task group tags. */
    default void collectMetrics(ClusterMetricCollector collector) {}
}
