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

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.logging.ILogger;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.concurrent.CompletionStage;

public class TaskExecutionContext {
    private final Task task;
    private final MemberServices memberServices;
    private final TaskExecutionService taskExecutionService;

    public TaskExecutionContext(
            Task task,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engineContext,
            TaskExecutionService taskExecutionService) {
        this.task = task;
        this.memberServices = new MemberServices(nodeEngine, engineContext);
        this.taskExecutionService = taskExecutionService;
    }

    /**
     * A child provides task capabilities through its Worker. It has no Hazelcast membership and
     * cannot use the Worker-only accessors.
     */
    protected TaskExecutionContext(Task task, TaskExecutionService taskExecutionService) {
        this.task = task;
        this.taskExecutionService = taskExecutionService;
        this.memberServices = null;
    }

    /** The thread backend uses the original synchronous writer lifecycle. */
    public TaskExecutionLease getExecutionLease() {
        return TaskExecutionLease.UNRESTRICTED;
    }

    public boolean isIsolatedProcess() {
        return false;
    }

    public boolean shouldDeferRestore(CompletableFuture<Void> restored) {
        return false;
    }

    public <E> CompletionStage<E> sendToMaster(Operation operation) {
        return NodeEngineUtil.sendOperationToMasterNode(member().nodeEngine, operation);
    }

    public <E> CompletionStage<E> sendToMember(Operation operation, Address memberID) {
        return NodeEngineUtil.sendOperationToMemberNode(member().nodeEngine, operation, memberID);
    }

    public ILogger getLogger() {
        return member().nodeEngine.getLogger(task.getClass());
    }

    public SeaTunnelMetricsContext getOrCreateMetricsContext(TaskLocation taskLocation) {
        return getStateStores()
                .metricsSnapshotStore()
                .getOrDefault(taskLocation, new SeaTunnelMetricsContext());
    }

    /** Error counters must remain authoritative on the cluster member. */
    public CounterStateStore<String> errorCounters() {
        return getStateStores().errorHandlerCounterStore();
    }

    public EngineStateStores getStateStores() {
        return member().engineContext.getStateStores();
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
        return member().nodeEngine.getHazelcastInstance();
    }

    private MemberServices member() {
        if (memberServices == null) {
            throw new UnsupportedOperationException(
                    "Cluster services are only available on the owning Worker");
        }
        return memberServices;
    }

    /** Only the local execution context can perform cluster operations directly. */
    private static final class MemberServices {
        private final NodeEngineImpl nodeEngine;
        private final SeaTunnelEngineContext engineContext;

        private MemberServices(NodeEngineImpl nodeEngine, SeaTunnelEngineContext engineContext) {
            this.nodeEngine = nodeEngine;
            this.engineContext = engineContext;
        }
    }
}
