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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointIDCounter;
import org.apache.seatunnel.engine.rpc.CheckpointTaskGateway;
import org.apache.seatunnel.engine.server.checkpoint.hazelcast.HazelcastCheckpointTaskGateway;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastCheckpointControlStore;

import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.Arrays;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;

/** 3.1 Java entry point for a pipeline checkpoint coordinator backed by the running-state map. */
public class CheckpointCoordinator extends PipelineCheckpointCoordinator {
    public CheckpointCoordinator(
            CheckpointManager manager,
            CheckpointStorage checkpointStorage,
            CheckpointConfig checkpointConfig,
            long jobId,
            CheckpointPlan plan,
            CheckpointIDCounter checkpointIdCounter,
            PipelineState pipelineState,
            ExecutorService executorService,
            IMap<Object, Object> runningJobStateIMap,
            boolean isStartWithSavePoint,
            CheckpointMonitorService checkpointMonitorService) {

        this(
                manager,
                checkpointStorage,
                checkpointConfig,
                jobId,
                plan,
                checkpointIdCounter,
                pipelineState,
                executorService,
                new HazelcastCheckpointControlStore<>(
                        runningJobStateIMap, jobId, plan.getPipelineId()),
                isStartWithSavePoint,
                checkpointMonitorService);
    }

    CheckpointCoordinator(
            CheckpointManager manager,
            CheckpointStorage checkpointStorage,
            CheckpointConfig checkpointConfig,
            long jobId,
            CheckpointPlan plan,
            CheckpointIDCounter counter,
            PipelineState pipelineState,
            ExecutorService executor,
            CheckpointControlStore<TaskLocation, TaskGroupLocation> store,
            boolean restoring,
            CheckpointMonitorService monitor) {
        super(
                manager,
                checkpointStorage,
                checkpointConfig,
                jobId,
                plan,
                counter,
                pipelineState,
                executor,
                store,
                restoring,
                monitor);
    }

    protected void reportedTask(TaskReportStatusOperation operation) {
        reportedTask(operation.getLocation(), operation.getStatus());
    }

    protected void acknowledgeTask(TaskAcknowledgeOperation operation) {
        acknowledgeTask(operation.getTaskLocation(), operation.getBarrier(), operation.getStates());
    }

    public InvocationFuture<?>[] notifyTaskStart() {
        return legacyInvocations(super.startPipelineTasks(legacyGateway()));
    }

    public InvocationFuture<?>[] triggerCheckpoint(CheckpointBarrier barrier) {
        return legacyInvocations(super.sendCheckpointBarriers(legacyGateway(), barrier));
    }

    public InvocationFuture<?>[] notifyCheckpointCompleted(CompletedCheckpoint checkpoint) {
        return legacyInvocations(super.sendCheckpointCompletions(legacyGateway(), checkpoint));
    }

    public InvocationFuture<?>[] notifyCheckpointEnd(CompletedCheckpoint checkpoint) {
        return legacyInvocations(super.sendCheckpointEnds(legacyGateway(), checkpoint));
    }

    private CheckpointTaskGateway legacyGateway() {
        CheckpointTaskGateway gateway = workerGateway();
        return gateway instanceof HazelcastCheckpointTaskGateway
                ? ((HazelcastCheckpointTaskGateway) gateway).legacyProtocol()
                : gateway;
    }

    private static InvocationFuture<?>[] legacyInvocations(CompletionStage<?>[] calls) {
        return Arrays.copyOf(calls, calls.length, InvocationFuture[].class);
    }
}
