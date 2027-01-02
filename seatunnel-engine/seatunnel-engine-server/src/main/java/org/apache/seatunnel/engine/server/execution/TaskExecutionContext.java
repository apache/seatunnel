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
        this.task = task;
        this.nodeEngine = nodeEngine;
        this.engineContext = engineContext;
        this.taskExecutionService = taskExecutionService;
        this.operations = new MemberTaskOperationGateway(nodeEngine);
        this.executionPolicy = TaskExecutionPolicy.UNRESTRICTED;
    }

    /** Binds a non-member task to the transport and policy supplied by its executor. */
    protected TaskExecutionContext(
            Task task,
            TaskExecutionService taskExecutionService,
            TaskOperationGateway operations,
            TaskExecutionPolicy executionPolicy) {
        this.task = task;
        this.taskExecutionService = taskExecutionService;
        this.operations = operations;
        this.executionPolicy = executionPolicy;
        this.nodeEngine = null;
        this.engineContext = null;
    }

    /** Returns the sole communication entry point for task code. */
    public TaskOperationGateway getOperations() {
        return operations;
    }

    /** Returns the execution controls installed before task initialization. */
    public TaskExecutionPolicy getExecutionPolicy() {
        return executionPolicy;
    }

    private NodeEngineImpl memberNode() {
        if (nodeEngine == null) {
            throw new IllegalStateException(
                    "Hazelcast access requires a cluster member. Send task operations through getOperations().");
        }
        return nodeEngine;
    }

    /** Member API retained for callers that require Hazelcast's InvocationFuture. */
    public <E> InvocationFuture<E> sendToMaster(Operation operation) {
        return NodeEngineUtil.sendOperationToMasterNode(memberNode(), operation);
    }

    /** Member API retained for callers that require Hazelcast's InvocationFuture. */
    public <E> InvocationFuture<E> sendToMember(Operation operation, Address memberID) {
        return NodeEngineUtil.sendOperationToMemberNode(memberNode(), operation, memberID);
    }

    public ILogger getLogger() {
        return memberNode().getLogger(task.getClass());
    }

    public SeaTunnelMetricsContext getOrCreateMetricsContext(TaskLocation taskLocation) {
        return getStateStores()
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
        return memberNode().getHazelcastInstance();
    }
}
