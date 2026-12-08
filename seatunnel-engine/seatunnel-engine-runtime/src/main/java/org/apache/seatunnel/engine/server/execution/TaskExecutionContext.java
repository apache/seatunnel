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

import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.WorkerTaskExecutor;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import java.util.Objects;

public class TaskExecutionContext {

    private final WorkerTaskGateway taskGateway;
    private final Task task;
    private final SeaTunnelEngineContext engineContext;
    private final WorkerTaskExecutor taskExecutionService;

    /** Creates a worker context backed by the supplied task transport. */
    public TaskExecutionContext(
            Task task,
            SeaTunnelEngineContext engineContext,
            WorkerTaskExecutor taskExecutionService,
            WorkerTaskGateway taskGateway) {
        this.task = task;
        this.engineContext = engineContext;
        this.taskExecutionService = taskExecutionService;
        this.taskGateway = Objects.requireNonNull(taskGateway, "taskGateway");
    }

    /** Returns the task transport bound when this worker was deployed. */
    public WorkerTaskGateway taskGateway() {
        return taskGateway;
    }

    public SeaTunnelMetricsContext getOrCreateMetricsContext(TaskLocation taskLocation) {
        if (!taskExecutionService.getEngineConfig().usesNativeMemberServices()) {
            SeaTunnelMetricsContext restored = taskGateway.readCoordinatorTaskMetrics(taskLocation);
            return restored == null ? new SeaTunnelMetricsContext() : restored;
        }
        return engineContext
                .getStateStores()
                .metricsSnapshotStore()
                .getOrDefault(taskLocation, new SeaTunnelMetricsContext());
    }

    public EngineStateStores getStateStores() {
        return engineContext.getStateStores();
    }

    public <T> T getTask() {
        return (T) task;
    }

    public WorkerTaskExecutor getTaskExecutionService() {
        return taskExecutionService;
    }

    public ClassLoaderService getClassLoaderService() {
        return taskExecutionService.getClassLoaderService();
    }
}
