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
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.rpc.hazelcast.LegacyWorkerContext;

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Objects;

public class TaskExecutionContext extends LegacyWorkerContext {

    private volatile WorkerTaskGateway taskGateway;
    private final Task task;
    private final SeaTunnelEngineContext engineContext;
    private final TaskExecutionService taskExecutionService;

    public TaskExecutionContext(
            Task task,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engineContext,
            TaskExecutionService taskExecutionService) {
        super(task, nodeEngine);
        this.task = task;
        this.engineContext = engineContext;
        this.taskExecutionService = taskExecutionService;
        if (engineContext != null && engineContext.getMemberBindings() != null) {
            this.taskGateway = engineContext.getMemberBindings().workerTaskGateway(this);
        }
    }

    /** Creates a worker context backed by the supplied task transport. */
    public TaskExecutionContext(
            Task task,
            SeaTunnelEngineContext engineContext,
            TaskExecutionService taskExecutionService,
            WorkerTaskGateway taskGateway) {
        super(task, null);
        this.task = task;
        this.engineContext = engineContext;
        this.taskExecutionService = taskExecutionService;
        this.taskGateway = Objects.requireNonNull(taskGateway, "taskGateway");
    }

    /** Returns the task transport bound when this worker was deployed. */
    public WorkerTaskGateway taskGateway() {
        WorkerTaskGateway gateway = taskGateway;
        if (gateway == null) {
            // 3.1.0 callers could construct their own engine context with only the state stores.
            synchronized (this) {
                gateway = taskGateway;
                if (gateway == null) {
                    taskGateway = gateway = legacyMemberBindings().workerTaskGateway(this);
                }
            }
        }
        return gateway;
    }

    public SeaTunnelMetricsContext getOrCreateMetricsContext(TaskLocation taskLocation) {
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

    public TaskExecutionService getTaskExecutionService() {
        return taskExecutionService;
    }

    public ClassLoaderService getClassLoaderService() {
        return taskExecutionService.getClassLoaderService();
    }
}
