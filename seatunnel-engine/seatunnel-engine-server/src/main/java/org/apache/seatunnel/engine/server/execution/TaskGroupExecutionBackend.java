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

import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;

/**
 * Experimental execution backend contract for {@link TaskExecutionService}.
 *
 * <p>Decouples worker-side task group deployment, cancellation, cleanup, operation forwarding, and
 * metrics reporting from whether task groups execute in local worker threads or in isolated job
 * JVMs.
 */
public interface TaskGroupExecutionBackend extends AutoCloseable {

    TaskDeployState deploy(
            TaskExecutionService host,
            TaskGroupImmutableInformation taskImmutableInfo,
            String sequence);

    TaskDeployState deploy(
            TaskExecutionService host, TaskGroupImmutableInformation taskImmutableInfo);

    void cancel(TaskExecutionService host, TaskGroupLocation taskGroupLocation);

    void clean(TaskExecutionService host, TaskGroupLocation taskGroupLocation);

    boolean isGroupActive(TaskExecutionService host, TaskGroupLocation taskGroupLocation);

    boolean forward(TaskExecutionService host, TaskLocation location, TracingOperation operation);

    void provideMetrics(
            TaskExecutionService host,
            MetricDescriptor descriptor,
            MetricsCollectionContext context);

    @Override
    void close();
}
