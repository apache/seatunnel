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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.ExecutionBackend;
import org.apache.seatunnel.engine.server.execution.ExecutionSnapshot;
import org.apache.seatunnel.engine.server.execution.SlotAdmission;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.process.JobProcessBackend;
import org.apache.seatunnel.engine.server.process.resource.JobProcessCgroup;
import org.apache.seatunnel.engine.server.process.resource.WorkerLoadProtection;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.internal.metrics.DynamicMetricsProvider;

import java.util.concurrent.Executor;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Predicate;

/**
 * The only binding between a cluster Worker and its execution implementation. A backend owns
 * execution commands. Slot admission, observation and transport are separate roles.
 */
final class WorkerExecution {
    final ExecutionBackend commands;
    final SlotAdmission admission;
    final DynamicMetricsProvider metrics;
    final BiFunction<TaskGroupLocation, Long, ExecutionSnapshot> probe;
    final Predicate<TaskGroupLocation> active;
    private final BiConsumer<TaskLocation, TracingOperation> forward;

    private WorkerExecution(
            ExecutionBackend commands,
            SlotAdmission admission,
            DynamicMetricsProvider metrics,
            BiFunction<TaskGroupLocation, Long, ExecutionSnapshot> probe,
            Predicate<TaskGroupLocation> active,
            BiConsumer<TaskLocation, TracingOperation> forward) {
        this.commands = commands;
        this.admission = admission;
        this.metrics = metrics;
        this.probe = probe;
        this.active = active;
        this.forward = forward;
    }

    static WorkerExecution local(TaskExecutionService tasks, ExecutionBackend commands) {
        return new WorkerExecution(
                commands,
                null,
                tasks::provideLocalMetrics,
                tasks::probeLocalExecution,
                tasks::isLocalGroupActive,
                null);
    }

    static WorkerExecution isolated(JobProcessBackend backend) {
        return new WorkerExecution(
                backend,
                backend,
                backend::provideMetrics,
                backend::snapshot,
                backend::isGroupActive,
                backend::invoke);
    }

    /** A local operation returns to its original handler without serializing the payload. */
    boolean forward(TaskLocation target, TracingOperation operation) {
        if (forward == null) {
            return false;
        }
        forward.accept(target, operation);
        return true;
    }

    /** Validate resource limits before allocating any scheduler or metrics threads. */
    static final class Factory {
        final SeaTunnelConfig config;
        private final JobProcessCgroup limits;
        private final boolean isolated;

        Factory(SeaTunnelConfig requested) {
            if (requested != null) {
                WorkerLoadProtection.capacity(requested.getEngineConfig());
            }
            limits = requested == null ? null : JobProcessCgroup.from(requested.getEngineConfig());
            isolated = requested != null && requested.getEngineConfig().getJobProcessLimit() > 0;
            // Thread workers keep their historical configuration source.
            config = isolated ? requested : ConfigProvider.locateAndGetSeaTunnelConfig();
        }

        boolean runsTasksLocally() {
            return !isolated;
        }

        WorkerExecution bind(
                TaskExecutionService tasks, SeaTunnelEngineContext context, Executor executor) {
            if (!isolated) {
                return tasks.localExecution();
            }
            return WorkerExecution.isolated(
                    new JobProcessBackend(
                            tasks,
                            config.getEngineConfig(),
                            context.getStateStores(),
                            executor,
                            limits));
        }
    }
}
