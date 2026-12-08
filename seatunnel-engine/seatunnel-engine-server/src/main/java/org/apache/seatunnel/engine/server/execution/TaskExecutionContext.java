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

import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.rpc.TaskRpcTransport;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;

public class TaskExecutionContext {

    private final Task task;
    private final NodeEngineImpl nodeEngine;
    private final SeaTunnelEngineContext engineContext;
    private final TaskExecutionService taskExecutionService;
    private final TaskRpcTransport rpcTransport;
    private final Address localAddress;

    public TaskExecutionContext(
            Task task,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engineContext,
            TaskExecutionService taskExecutionService) {
        this(task, nodeEngine, engineContext, taskExecutionService, null);
    }

    /**
     * Creates a context that may run without a Hazelcast node.
     *
     * @param task executing task
     * @param nodeEngine Hazelcast node engine, or {@code null} when the task runs on the quorum
     *     control plane
     * @param engineContext engine services
     * @param taskExecutionService task execution service
     * @param rpcTransport transport for coordinator-directed operations; when {@code null} they
     *     take the Hazelcast path
     */
    public TaskExecutionContext(
            Task task,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engineContext,
            TaskExecutionService taskExecutionService,
            TaskRpcTransport rpcTransport) {
        this(task, nodeEngine, engineContext, taskExecutionService, rpcTransport, null);
    }

    /**
     * Creates a context that may run without a Hazelcast node.
     *
     * @param task executing task
     * @param nodeEngine Hazelcast node engine, or {@code null} when the task runs on the quorum
     *     control plane
     * @param engineContext engine services
     * @param taskExecutionService task execution service
     * @param rpcTransport transport for coordinator- and member-directed operations; when {@code
     *     null} they take the Hazelcast path
     * @param localAddress address this node advertises to other members, or {@code null} when the
     *     Hazelcast operation context supplies it
     */
    public TaskExecutionContext(
            Task task,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engineContext,
            TaskExecutionService taskExecutionService,
            TaskRpcTransport rpcTransport,
            Address localAddress) {
        this.task = task;
        this.nodeEngine = nodeEngine;
        this.engineContext = engineContext;
        this.taskExecutionService = taskExecutionService;
        this.rpcTransport = rpcTransport;
        this.localAddress = localAddress;
    }

    /**
     * Sends an operation to the coordinator.
     *
     * <p>An operation that is already an {@link RpcOperation} goes over the configured transport;
     * everything else, and every operation when no transport is configured, keeps using the
     * Hazelcast operation service. The return type is the common future type both paths produce, so
     * callers do not change when the transport does.
     *
     * @param operation operation to send
     * @param <E> response type
     * @return future of the response
     */
    @SuppressWarnings("unchecked")
    public <E> java.util.concurrent.CompletableFuture<E> sendToMaster(Operation operation) {
        TaskRpcTransport transport = this.rpcTransport;
        if (transport != null && operation instanceof RpcOperation) {
            return (java.util.concurrent.CompletableFuture<E>)
                    transport.callCoordinator((RpcOperation) operation);
        }
        if (nodeEngine == null) {
            throw new ClusterUnavailableException(
                    "Task "
                            + task
                            + " has no Hazelcast node and no RPC transport; cannot send operation "
                            + operation.getClass().getSimpleName()
                            + " to the coordinator");
        }
        return NodeEngineUtil.sendOperationToMasterNode(nodeEngine, operation);
    }

    /**
     * Sends an operation to another member.
     *
     * <p>An {@link RpcOperation} goes over the configured transport, which reaches the member
     * directly; everything else, and every operation when no transport is configured, keeps using
     * the Hazelcast operation service. A node without either fails with a control-plane error
     * instead of a null pointer.
     *
     * @param operation operation to send
     * @param memberID target member
     * @param <E> response type
     * @return future of the response
     */
    @SuppressWarnings("unchecked")
    public <E> java.util.concurrent.CompletableFuture<E> sendToMember(
            Operation operation, Address memberID) {
        TaskRpcTransport transport = this.rpcTransport;
        if (transport != null && operation instanceof RpcOperation) {
            RpcOperation rpcOperation = (RpcOperation) operation;
            rpcOperation.setCallerAddress(localAddress);
            return (java.util.concurrent.CompletableFuture<E>)
                    transport.callMember(memberID, rpcOperation);
        }
        if (nodeEngine == null) {
            throw new ClusterUnavailableException(
                    "Task "
                            + task
                            + " cannot send operation "
                            + operation.getClass().getSimpleName()
                            + " to member "
                            + memberID
                            + ": member-directed routing is only available on the Hazelcast control plane");
        }
        return NodeEngineUtil.sendOperationToMemberNode(nodeEngine, operation, memberID);
    }

    public Logger getLogger() {
        return LoggerFactory.getLogger(task.getClass());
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
