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
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointIDCounter;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.rpc.CheckpointTaskGateway;
import org.apache.seatunnel.engine.server.checkpoint.hazelcast.HazelcastCheckpointTaskGateway;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeAfterCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeBeforeCheckpointOperation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobController;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastCheckpointControlStore;

import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.function.BiFunction;
import java.util.function.Supplier;

/** 3.1 Java entry point for constructing a checkpoint manager using a Hazelcast member and map. */
public class CheckpointManager extends JobCheckpointManager {
    private final CheckpointTaskGateway releasedTasks;

    public CheckpointManager(
            long jobId,
            boolean isRestoreJob,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            NodeEngine nodeEngine,
            JobMaster jobMaster,
            Map<Integer, CheckpointPlan> checkpointPlanMap,
            CheckpointConfig checkpointConfig,
            CheckpointStorage checkpointStorage,
            ExecutorService executorService,
            IMap<Object, Object> runningJobStateIMap,
            SeaTunnelEngineContext engineContext,
            CheckpointMonitorService checkpointMonitorService) {
        this(
                jobId,
                isRestoreJob,
                restoreMode,
                restoreSourceJobId,
                false,
                nodeEngine,
                jobMaster,
                checkpointPlanMap,
                checkpointConfig,
                checkpointStorage,
                executorService,
                runningJobStateIMap,
                engineContext,
                checkpointMonitorService);
    }

    /**
     * @param masterFailoverRestore true when the job is being restored after a master node
     *     switch/restart. The latest completed checkpoint of this job itself is preferred in that
     *     case, falling back to {@code restoreSourceJobId}/{@code restoreMode} only when this job
     *     has not completed any checkpoint yet.
     */
    public CheckpointManager(
            long jobId,
            boolean isRestoreJob,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            boolean masterFailoverRestore,
            NodeEngine nodeEngine,
            JobMaster jobMaster,
            Map<Integer, CheckpointPlan> checkpointPlanMap,
            CheckpointConfig checkpointConfig,
            CheckpointStorage checkpointStorage,
            ExecutorService executorService,
            IMap<Object, Object> runningJobStateIMap,
            SeaTunnelEngineContext engineContext,
            CheckpointMonitorService checkpointMonitorService) {
        super(
                jobId,
                isRestoreJob,
                restoreMode,
                restoreSourceJobId,
                masterFailoverRestore,
                () ->
                        new HazelcastCheckpointTaskGateway(
                                nodeEngine,
                                group ->
                                        HazelcastMemberEndpoints.toEndpoint(
                                                jobMaster.queryTaskGroupAddress(group))),
                jobMaster,
                checkpointPlanMap,
                checkpointConfig,
                checkpointStorage,
                executorService,
                engineContext,
                checkpointMonitorService,
                (job, pipeline) ->
                        new HazelcastCheckpointControlStore<>(runningJobStateIMap, job, pipeline));
        this.releasedTasks =
                ((HazelcastCheckpointTaskGateway) super.taskGateway())
                        .legacyProtocol(this::sendOperationToMemberNode);
    }

    /** Creates legacy coordinator handles while using the member's selected services. */
    public CheckpointManager(
            long jobId,
            boolean isRestoreJob,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            boolean masterFailoverRestore,
            Supplier<CheckpointTaskGateway> taskGateway,
            JobController jobMaster,
            Map<Integer, CheckpointPlan> checkpointPlanMap,
            CheckpointConfig checkpointConfig,
            CheckpointStorage checkpointStorage,
            ExecutorService executorService,
            SeaTunnelEngineContext engineContext,
            CheckpointMonitorService checkpointMonitorService,
            BiFunction<Long, Integer, CheckpointControlStore<TaskLocation, TaskGroupLocation>>
                    controlStores) {
        super(
                jobId,
                isRestoreJob,
                restoreMode,
                restoreSourceJobId,
                masterFailoverRestore,
                taskGateway,
                jobMaster,
                checkpointPlanMap,
                checkpointConfig,
                checkpointStorage,
                executorService,
                engineContext,
                checkpointMonitorService,
                controlStores);
        this.releasedTasks = null;
    }

    @Override
    CheckpointTaskGateway taskGateway() {
        return releasedTasks == null ? super.taskGateway() : releasedTasks;
    }

    /**
     * Dispatches one checkpoint operation for callers using the 3.1 constructor. Subclasses may
     * override this hook to supply the task response.
     *
     * @param operation task operation with its destination
     * @return the invocation on the owning member
     */
    protected InvocationFuture<?> sendOperationToMemberNode(TaskOperation operation) {
        CheckpointTaskGateway gateway = super.taskGateway();
        if (gateway instanceof HazelcastCheckpointTaskGateway) {
            return ((HazelcastCheckpointTaskGateway) gateway).invokeOperation(operation);
        }
        throw new UnsupportedOperationException(
                "The configured checkpoint gateway cannot send a Hazelcast operation");
    }

    @Override
    protected CheckpointCoordinator createCoordinator(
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
        return new CheckpointCoordinator(
                this,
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

    @Override
    public CheckpointCoordinator getCheckpointCoordinator(int pipelineId) {
        return (CheckpointCoordinator) super.getCheckpointCoordinator(pipelineId);
    }

    public void reportedTask(TaskReportStatusOperation operation) {
        reportedTask(operation.getLocation(), operation.getStatus());
    }

    public void acknowledgeTask(TaskAcknowledgeOperation operation) {
        acknowledgeTask(operation.getTaskLocation(), operation.getBarrier(), operation.getStates());
    }

    public void triggerSchemaChangeBeforeCheckpoint(
            TriggerSchemaChangeBeforeCheckpointOperation operation) {
        triggerSchemaChangeBeforeCheckpoint(operation.getTaskLocation());
    }

    public void triggerSchemaChangeAfterCheckpoint(
            TriggerSchemaChangeAfterCheckpointOperation operation) {
        triggerSchemaChangeAfterCheckpoint(operation.getTaskLocation());
    }
}
