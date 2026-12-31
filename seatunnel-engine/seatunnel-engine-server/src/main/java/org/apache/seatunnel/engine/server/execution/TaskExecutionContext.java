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
import org.apache.seatunnel.engine.server.execution.gateway.MemberTaskOperationGateway;
import org.apache.seatunnel.engine.server.execution.gateway.TaskOperationGateway;
import org.apache.seatunnel.engine.server.execution.policy.TaskExecutionPolicy;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.logging.ILogger;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.Objects;

public class TaskExecutionContext {

    private final Task task;
    private final NodeEngineImpl nodeEngine;
    private final SeaTunnelEngineContext engineContext;
    private final TaskExecutionService taskExecutionService;
    private final TaskOperationGateway operations;
    private final TaskExecutionPolicy executionPolicy;

    public TaskExecutionContext(
            Task task,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engineContext,
            TaskExecutionService taskExecutionService) {
        this(
                task,
                nodeEngine,
                engineContext,
                taskExecutionService,
                new MemberTaskOperationGateway(nodeEngine),
                TaskExecutionPolicy.UNRESTRICTED);
    }

    /**
     * Binds the gateway and execution policy before the task starts. A callback must keep the
     * policy of the execution that scheduled it, even if a new task now occupies the same location.
     *
     * @param task task receiving this context
     * @param nodeEngine local member used by the existing member-specific methods
     * @param engineContext owner of the worker's state stores
     * @param taskExecutionService worker service managing the task group
     * @param operations gateway used for task-originated operations
     * @param executionPolicy controls for this execution, including its lease
     */
    protected TaskExecutionContext(
            Task task,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engineContext,
            TaskExecutionService taskExecutionService,
            TaskOperationGateway operations,
            TaskExecutionPolicy executionPolicy) {
        this.task = task;
        this.nodeEngine = nodeEngine;
        this.engineContext = engineContext;
        this.taskExecutionService = taskExecutionService;
        this.operations = Objects.requireNonNull(operations, "operations");
        this.executionPolicy = Objects.requireNonNull(executionPolicy, "executionPolicy");
    }

    /**
     * Returns the gateway for outgoing task calls. Use the returned stage directly for asynchronous
     * notifications. Only convert it to a future at a call site that already waits for a reply.
     *
     * @return the gateway bound to this execution context
     */
    public TaskOperationGateway getOperations() {
        return operations;
    }

    /** @return the policy bound to this task execution for its entire lifetime */
    public TaskExecutionPolicy getExecutionPolicy() {
        return executionPolicy;
    }

    /**
     * Retains the member API for callers that need an {@link InvocationFuture} or a plain {@link
     * Operation}.
     */
    public <E> InvocationFuture<E> sendToMaster(Operation operation) {
        return NodeEngineUtil.sendOperationToMasterNode(nodeEngine, operation);
    }

    /** Member-specific counterpart to {@link #sendToMaster(Operation)} for a known address. */
    public <E> InvocationFuture<E> sendToMember(Operation operation, Address memberID) {
        return NodeEngineUtil.sendOperationToMemberNode(nodeEngine, operation, memberID);
    }

    public ILogger getLogger() {
        return nodeEngine.getLogger(task.getClass());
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

    public HazelcastInstance getInstance() {
        return nodeEngine.getHazelcastInstance();
    }
}
