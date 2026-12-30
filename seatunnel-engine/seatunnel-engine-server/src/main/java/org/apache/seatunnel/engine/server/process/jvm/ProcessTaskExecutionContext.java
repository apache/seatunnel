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

package org.apache.seatunnel.engine.server.process.jvm;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionLease;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.process.ipc.TaskIpc;

import com.hazelcast.cluster.Address;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.concurrent.CompletionStage;

/**
 * {@link TaskExecutionContext} used inside an isolated job JVM, routing cluster RPCs, metrics
 * restoration, and error counters through the owning worker's {@link JobProcessChannel}.
 */
public final class ProcessTaskExecutionContext extends TaskExecutionContext {
    private final TaskIpc commands;
    private final TaskExecutionLease lease;

    ProcessTaskExecutionContext(
            Task task,
            TaskExecutionService taskExecutionService,
            TaskIpc commands,
            TaskExecutionLease lease) {
        super(task, null, null, taskExecutionService);
        this.commands = commands;
        this.lease = java.util.Objects.requireNonNull(lease);
    }

    @Override
    public TaskExecutionLease getExecutionLease() {
        return lease;
    }

    @Override
    public boolean isIsolatedProcess() {
        return true;
    }

    @Override
    public boolean shouldDeferRestore(CompletableFuture<Void> restored) {
        return !getTaskExecutionService().tryStartProcessRestore(restored);
    }

    @Override
    public <E> CompletionStage<E> sendToMaster(Operation operation) {
        return commands.sendToMaster(operation);
    }

    @Override
    public <E> CompletionStage<E> sendToMember(Operation operation, Address memberID) {
        return commands.sendToMember(operation, memberID);
    }

    @Override
    public ILogger getLogger() {
        return Logger.getLogger(getTask().getClass());
    }

    @Override
    public SeaTunnelMetricsContext getOrCreateMetricsContext(TaskLocation taskLocation) {
        return getTaskExecutionService().loadProcessMetrics(taskLocation);
    }

    @Override
    public CounterStateStore<String> errorCounters() {
        return getTaskExecutionService().processErrorCounters();
    }
}
