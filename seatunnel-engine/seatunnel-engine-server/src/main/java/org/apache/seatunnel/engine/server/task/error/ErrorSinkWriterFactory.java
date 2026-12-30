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

package org.apache.seatunnel.engine.server.task.error;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.policy.TaskExecutionLease;

/** Creates the error writer shared by a stage's row handlers and checkpoint callbacks. */
public final class ErrorSinkWriterFactory {

    private ErrorSinkWriterFactory() {}

    /**
     * Opens the configured error sink with the task's write lease before its drain thread starts.
     *
     * @param stageConfig error handling policy of the sink or transform
     * @param location task that owns the writer
     * @param executionContext supplies the plugin class loader and execution policy
     * @param metricsContext stage metrics
     * @param listener event destination for the error sink
     * @param <T> input row type
     * @return the synchronized writer, or null when the stage has no configured error route
     */
    public static <T> ErrorSinkRowWriter<T> create(
            StageErrorConfig stageConfig,
            TaskLocation location,
            TaskExecutionContext executionContext,
            MetricsContext metricsContext,
            EventListener listener) {
        if (stageConfig.getMode() != ErrorHandlerMode.ROUTE) {
            return null;
        }
        ErrorSinkConfig sinkConfig = stageConfig.getSink();
        if (sinkConfig == null || !sinkConfig.isConfigured()) {
            return null;
        }
        DefaultErrorSinkWriter<T> writer =
                new DefaultErrorSinkWriter<>(
                        stageConfig,
                        sinkConfig,
                        location.getJobId(),
                        location.getTaskIndex(),
                        executionContext.getClassLoaderService(),
                        metricsContext,
                        listener);
        writer.open(TaskExecutionLease.forContext(executionContext));
        return new SynchronizedErrorSinkRowWriter<>(writer);
    }
}
