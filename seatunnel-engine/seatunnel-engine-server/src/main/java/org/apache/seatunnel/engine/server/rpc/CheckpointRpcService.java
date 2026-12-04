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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.cluster.rpc.RpcRegistry;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;

import lombok.extern.slf4j.Slf4j;

import java.util.Objects;

/**
 * Registers the checkpoint control surface in the engine RPC registry.
 *
 * <p>The handlers resolve the job master on every call, so a node that becomes coordinator after a
 * switch serves the methods without being re-registered.
 */
@Slf4j
@Experimental
public final class CheckpointRpcService {

    private CheckpointRpcService() {}

    /**
     * Registers the checkpoint methods for one node.
     *
     * @param registry transport-neutral registry of the node
     * @param server server that owns the coordinator
     * @throws IllegalStateException when one of the methods is already registered
     */
    public static void register(RpcRegistry registry, SeaTunnelServer server) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(server, "server");
        registry.register(
                CheckpointRpc.CLOSE_IDLE_READER,
                request -> {
                    CheckpointRpc.JobTaskRequest decoded =
                            CheckpointRpc.decodeJobTaskRequest(request);
                    checkpointManager(server, decoded.getJobId())
                            .readyToCloseIdleTask(decoded.getTaskLocation());
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.LAST_CHECKPOINT_NOTIFY,
                request -> {
                    CheckpointRpc.JobTaskRequest decoded =
                            CheckpointRpc.decodeJobTaskRequest(request);
                    checkpointManager(server, decoded.getJobId())
                            .readyToClose(decoded.getTaskLocation());
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.SCHEMA_CHANGE_BEFORE,
                request -> {
                    TaskLocation location = CheckpointRpc.decodeTaskLocationRequest(request);
                    checkpointManager(server, location.getJobId())
                            .triggerSchemaChangeBeforeCheckpoint(location);
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.SCHEMA_CHANGE_AFTER,
                request -> {
                    TaskLocation location = CheckpointRpc.decodeTaskLocationRequest(request);
                    checkpointManager(server, location.getJobId())
                            .triggerSchemaChangeAfterCheckpoint(location);
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.CHECKPOINT_END,
                request -> {
                    CheckpointRpc.TaskCheckpointRequest decoded =
                            CheckpointRpc.decodeTaskCheckpointRequest(request);
                    runOnTask(
                            server,
                            decoded.getTaskLocation(),
                            task -> task.notifyCheckpointEnd(decoded.getCheckpointId()));
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.CHECKPOINT_FINISHED,
                request -> {
                    CheckpointRpc.TaskCheckpointRequest decoded =
                            CheckpointRpc.decodeTaskCheckpointRequest(request);
                    runOnTask(
                            server,
                            decoded.getTaskLocation(),
                            task -> {
                                if (decoded.isSuccessful()) {
                                    task.notifyCheckpointComplete(decoded.getCheckpointId());
                                } else {
                                    task.notifyCheckpointAborted(decoded.getCheckpointId());
                                }
                            });
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.CHECKPOINT_ERROR_REPORT,
                request -> {
                    CheckpointRpc.CheckpointErrorRequest decoded =
                            CheckpointRpc.decodeCheckpointErrorRequest(request);
                    checkpointManager(server, decoded.getTaskLocation().getJobId())
                            .reportCheckpointErrorFromTask(
                                    decoded.getTaskLocation(), decoded.getErrorMsg());
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.TASK_ACKNOWLEDGE,
                request -> {
                    CheckpointRpc.TaskAcknowledgeRequest decoded =
                            CheckpointRpc.decodeTaskAcknowledgeRequest(request);
                    checkpointManager(server, decoded.getTaskLocation().getJobId())
                            .acknowledgeTask(
                                    decoded.getTaskLocation(),
                                    decoded.getBarrier(),
                                    decoded.getStates());
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.TRIGGER_BARRIER,
                request -> {
                    CheckpointRpc.TaskBarrierRequest decoded =
                            CheckpointRpc.decodeTaskBarrierRequest(request);
                    triggerBarrier(server, decoded);
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.SINK_PREPARE_COMMIT,
                request -> {
                    CheckpointRpc.SinkPrepareCommitRequest decoded =
                            CheckpointRpc.decodeSinkPrepareCommitRequest(request);
                    prepareSinkCommit(server, decoded);
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.TASK_REPORT_STATUS,
                request -> {
                    CheckpointRpc.TaskStatusRequest decoded =
                            CheckpointRpc.decodeTaskStatusRequest(request);
                    RetryUtils.retryWithException(
                            () -> {
                                checkpointManager(server, decoded.getTaskLocation().getJobId())
                                        .reportedTask(
                                                decoded.getTaskLocation(), decoded.getStatus());
                                return null;
                            },
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    exception -> true,
                                    Constant.OPERATION_RETRY_SLEEP));
                    return CheckpointRpc.encodeEmptyResponse();
                });
    }

    /**
     * Removes the checkpoint methods from one node.
     *
     * @param registry transport-neutral registry of the node
     */
    public static void unregister(RpcRegistry registry) {
        registry.unregister(CheckpointRpc.CLOSE_IDLE_READER);
        registry.unregister(CheckpointRpc.LAST_CHECKPOINT_NOTIFY);
        registry.unregister(CheckpointRpc.SCHEMA_CHANGE_BEFORE);
        registry.unregister(CheckpointRpc.SCHEMA_CHANGE_AFTER);
        registry.unregister(CheckpointRpc.CHECKPOINT_END);
        registry.unregister(CheckpointRpc.CHECKPOINT_FINISHED);
        registry.unregister(CheckpointRpc.CHECKPOINT_ERROR_REPORT);
        registry.unregister(CheckpointRpc.TASK_REPORT_STATUS);
        registry.unregister(CheckpointRpc.TASK_ACKNOWLEDGE);
        registry.unregister(CheckpointRpc.TRIGGER_BARRIER);
        registry.unregister(CheckpointRpc.SINK_PREPARE_COMMIT);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void prepareSinkCommit(
            SeaTunnelServer server, CheckpointRpc.SinkPrepareCommitRequest request)
            throws Exception {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        SinkAggregatedCommitterTask committerTask =
                taskExecutionService.getTask(request.getTaskLocation());
        ClassLoader taskClassLoader =
                taskExecutionService
                        .getExecutionContext(request.getTaskLocation().getTaskGroupLocation())
                        .getClassLoader(committerTask.getTaskID());
        ClassLoader mainClassLoader = Thread.currentThread().getContextClassLoader();
        if (request.getCommitInfos() != null) {
            Object deserializeCommitInfo;
            try {
                Thread.currentThread().setContextClassLoader(taskClassLoader);
                deserializeCommitInfo =
                        committerTask
                                .getCommitInfoSerializer()
                                .deserialize(request.getCommitInfos());
            } finally {
                Thread.currentThread().setContextClassLoader(mainClassLoader);
            }
            committerTask.receivedWriterCommitInfo(
                    request.getBarrier().getId(), deserializeCommitInfo);
        }
        committerTask.triggerBarrier(request.getBarrier());
    }

    private static void triggerBarrier(
            SeaTunnelServer server, CheckpointRpc.TaskBarrierRequest request) throws Exception {
        TaskLocation location = request.getTaskLocation();
        RetryUtils.retryWithException(
                () -> {
                    Task task =
                            server.getTaskExecutionService()
                                    .getExecutionContext(location.getTaskGroupLocation())
                                    .getTaskGroup()
                                    .getTask(location.getTaskID());
                    task.getExecutionContext()
                            .getTaskExecutionService()
                            .asyncExecuteFunction(
                                    location.getTaskGroupLocation(),
                                    () -> {
                                        try {
                                            log.debug("checkpoint barrier [{}]", location);
                                            task.triggerBarrier(request.getBarrier());
                                        } catch (Exception e) {
                                            task.getExecutionContext()
                                                    .sendToMaster(
                                                            new CheckpointErrorReportOperation(
                                                                    location, e));
                                        }
                                    });
                    return null;
                },
                new RetryUtils.RetryMaterial(
                        Constant.OPERATION_RETRY_TIME,
                        true,
                        exception ->
                                exception instanceof TaskGroupContextNotFoundException
                                        && !server.taskIsEnded(location.getTaskGroupLocation()),
                        Constant.OPERATION_RETRY_SLEEP));
    }

    private static CheckpointManager checkpointManager(SeaTunnelServer server, long jobId) {
        return server.getCoordinatorService().getJobMaster(jobId).getCheckpointManager();
    }

    private static void runOnTask(SeaTunnelServer server, TaskLocation location, TaskAction action)
            throws Exception {
        RetryUtils.retryWithException(
                () -> {
                    try {
                        TaskGroupContext groupContext =
                                server.getTaskExecutionService()
                                        .getExecutionContext(location.getTaskGroupLocation());
                        Task task = groupContext.getTaskGroup().getTask(location.getTaskID());
                        ClassLoader previous = Thread.currentThread().getContextClassLoader();
                        try {
                            Thread.currentThread()
                                    .setContextClassLoader(
                                            groupContext.getClassLoader(location.getTaskID()));
                            action.run(task);
                        } finally {
                            Thread.currentThread().setContextClassLoader(previous);
                        }
                    } catch (Exception e) {
                        throw new SeaTunnelEngineException(ExceptionUtils.getMessage(e));
                    }
                    return null;
                },
                new RetryUtils.RetryMaterial(
                        Constant.OPERATION_RETRY_TIME,
                        true,
                        exception ->
                                exception instanceof TaskGroupContextNotFoundException
                                        && !server.taskIsEnded(location.getTaskGroupLocation()),
                        Constant.OPERATION_RETRY_SLEEP));
    }

    @FunctionalInterface
    private interface TaskAction {
        void run(Task task) throws Exception;
    }
}
