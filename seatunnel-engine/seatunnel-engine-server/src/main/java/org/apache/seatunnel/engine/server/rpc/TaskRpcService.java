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
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.tracing.MDCContext;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.engine.cluster.rpc.RpcRegistry;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.EngineRpcTarget;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.AbstractTask;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.telemetry.log.TaskLogManagerService;

import com.hazelcast.cluster.Address;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Registers the task-group control surface in the engine RPC registry.
 *
 * <p>The handlers answer from the worker's {@link
 * org.apache.seatunnel.engine.server.TaskExecutionService} and are registered by every node, so a
 * coordinator can ask a worker whether it still runs a task group through either transport.
 */
@Slf4j
@Experimental
public final class TaskRpcService {

    private TaskRpcService() {}

    /**
     * Registers every task method of one node.
     *
     * <p>This keeps a single-member deployment working. A split deployment registers only the half
     * it serves: a controller the coordinator half, a worker the data-plane half.
     *
     * @param registry transport-neutral registry of the node
     * @param server server that owns the task execution service and the coordinator
     * @throws IllegalStateException when one of the methods is already registered
     */
    public static void register(RpcRegistry registry, EngineRpcTarget server) {
        registerCoordinatorMethods(registry, server);
        registerWorkerMethods(registry, server);
    }

    /**
     * Registers the task methods a worker sends to the coordinator.
     *
     * @param registry transport-neutral registry of the node
     * @param server server that owns the coordinator
     * @throws IllegalStateException when one of the methods is already registered
     */
    public static void registerCoordinatorMethods(RpcRegistry registry, EngineRpcTarget server) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(server, "server");
        registry.register(
                TaskRpc.TASK_STATUS_UPDATE,
                request -> {
                    TaskRpc.TaskStatusUpdateRequest decoded =
                            TaskRpc.decodeTaskStatusUpdateRequest(request);
                    MDCContext context = decoded.getContext();
                    try (MDCContext ignored = context == null ? null : context.activate()) {
                        server.getCoordinatorService().updateTaskExecutionState(decoded.getState());
                        return TaskRpc.encodeEmptyResponse();
                    }
                });
        registry.register(
                TaskRpc.TASK_GROUP_ADDRESS,
                request -> {
                    TaskLocation location = TaskRpc.decodeTaskLocationRequest(request);
                    Address address =
                            RetryUtils.retryWithException(
                                    () ->
                                            server.getCoordinatorService()
                                                    .getJobMaster(location.getJobId())
                                                    .queryTaskGroupAddress(
                                                            location.getTaskGroupLocation()),
                                    new RetryUtils.RetryMaterial(
                                            Constant.OPERATION_RETRY_TIME,
                                            true,
                                            Objects::nonNull,
                                            Constant.OPERATION_RETRY_SLEEP));
                    return TaskRpc.encodeAddressResponse(address);
                });
    }

    /**
     * Registers the task methods the coordinator sends to a worker.
     *
     * @param registry transport-neutral registry of the node
     * @param server server that owns the task execution service
     * @throws IllegalStateException when one of the methods is already registered
     */
    public static void registerWorkerMethods(RpcRegistry registry, EngineRpcTarget server) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(server, "server");
        registry.register(
                TaskRpc.TASK_GROUP_EXECUTING,
                request -> {
                    TaskRpc.TaskGroupExecutingRequest decoded =
                            TaskRpc.decodeTaskGroupExecutingRequest(request);
                    MDCContext context = decoded.getContext();
                    try (MDCContext ignored = context == null ? null : context.activate()) {
                        return TaskRpc.encodeBooleanResponse(
                                isExecuting(server, decoded.getLocation()));
                    }
                });
        registry.register(
                TaskRpc.DEPLOY_TASK,
                request -> {
                    TaskRpc.DeployTaskRequest decoded = TaskRpc.decodeDeployTaskRequest(request);
                    MDCContext context = decoded.getContext();
                    try (MDCContext ignored = context == null ? null : context.activate()) {
                        SlotProfile slotProfile =
                                new SlotProfile(
                                        decoded.getWorker(), decoded.getSlotId(), null, null);
                        TaskDeployState state =
                                server.getSlotService()
                                        .getSlotContext(slotProfile)
                                        .getTaskExecutionService()
                                        .deployTask(decoded.getGroup());
                        return TaskRpc.encodeTaskDeployStateResponse(state);
                    }
                });
        registry.register(
                TaskRpc.COLLECT_JOB_METRICS,
                request -> {
                    TaskRpc.CollectJobMetricsRequest decoded =
                            TaskRpc.decodeCollectJobMetricsRequest(request);
                    return TaskRpc.encodeRawJobMetricsResponse(
                            server.getTaskMetricsSource()
                                    .collectJobMetrics(
                                            decoded.getRunningJobIds(),
                                            decoded.getMetricNamePrefixes()));
                });
        registry.register(
                TaskRpc.COLLECT_TASK_GROUP_METRICS,
                request ->
                        TaskRpc.encodeRawJobMetricsResponse(
                                server.getTaskMetricsSource()
                                        .collectTaskGroupMetrics(
                                                TaskRpc.decodeCollectTaskGroupMetricsRequest(
                                                        request))));
        registry.register(
                TaskRpc.CANCEL_TASK_GROUP,
                request -> {
                    TaskRpc.TaskGroupRequest decoded = TaskRpc.decodeTaskGroupRequest(request);
                    MDCContext context = decoded.getContext();
                    try (MDCContext ignored = context == null ? null : context.activate()) {
                        server.getTaskExecutionService().cancelTaskGroup(decoded.getLocation());
                        return TaskRpc.encodeEmptyResponse();
                    }
                });
        registry.register(
                TaskRpc.CLEAN_TASK_GROUP_CONTEXT,
                request -> {
                    TaskRpc.TaskGroupRequest decoded = TaskRpc.decodeTaskGroupRequest(request);
                    MDCContext context = decoded.getContext();
                    try (MDCContext ignored = context == null ? null : context.activate()) {
                        server.getTaskExecutionService()
                                .notifyCleanTaskGroupContext(decoded.getLocation());
                        return TaskRpc.encodeEmptyResponse();
                    }
                });
        registry.register(
                TaskRpc.CLOSE_READER,
                request -> {
                    TaskLocation location = TaskRpc.decodeTaskLocationRequest(request);
                    retryOnTaskContext(
                            server,
                            location,
                            () -> {
                                Task task = server.getTaskExecutionService().getTask(location);
                                task.close();
                            });
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.SOURCE_NO_MORE_ELEMENT,
                request -> {
                    TaskRpc.SourceNoMoreElementRequest decoded =
                            TaskRpc.decodeSourceNoMoreElementRequest(request);
                    TaskLocation current = decoded.getCurrentTask();
                    TaskLocation enumerator = decoded.getEnumeratorTask();
                    retryOnTaskContext(
                            server,
                            enumerator,
                            () -> {
                                ClassLoader classLoader =
                                        server.getTaskExecutionService()
                                                .getExecutionContext(
                                                        enumerator.getTaskGroupLocation())
                                                .getClassLoader(enumerator.getTaskID());
                                ClassLoader previous =
                                        Thread.currentThread().getContextClassLoader();
                                try {
                                    Thread.currentThread().setContextClassLoader(classLoader);
                                    SourceSplitEnumeratorTask<?> task =
                                            server.getTaskExecutionService().getTask(enumerator);
                                    task.readerFinished(current);
                                } finally {
                                    Thread.currentThread().setContextClassLoader(previous);
                                }
                            });
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.SOURCE_READER_EVENT,
                request -> {
                    TaskRpc.SourceEventRequest decoded = TaskRpc.decodeSourceEventRequest(request);
                    TaskLocation enumerator = decoded.getTaskLocation();
                    retryOnTaskContext(
                            server,
                            enumerator,
                            () -> {
                                SourceSplitEnumeratorTask<?> task =
                                        server.getTaskExecutionService().getTask(enumerator);
                                ClassLoader classLoader =
                                        server.getTaskExecutionService()
                                                .getExecutionContext(
                                                        enumerator.getTaskGroupLocation())
                                                .getClassLoader(task.getTaskID());
                                task.handleSourceEvent(
                                        decoded.getCurrentTaskLocation().getTaskIndex(),
                                        SerializationUtils.deserialize(
                                                decoded.getSourceEvent(), classLoader));
                            });
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.SOURCE_ENUMERATOR_EVENT,
                request -> {
                    TaskRpc.SourceEventRequest decoded = TaskRpc.decodeSourceEventRequest(request);
                    TaskLocation reader = decoded.getTaskLocation();
                    retryOnTaskContext(
                            server,
                            reader,
                            () -> {
                                SourceSeaTunnelTask<?, ?> task =
                                        server.getTaskExecutionService().getTask(reader);
                                ClassLoader classLoader =
                                        server.getTaskExecutionService()
                                                .getExecutionContext(reader.getTaskGroupLocation())
                                                .getClassLoader(task.getTaskID());
                                task.receivedSourceEvent(
                                        SerializationUtils.deserialize(
                                                decoded.getSourceEvent(), classLoader));
                            });
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.ASSIGN_SPLIT,
                request -> {
                    TaskRpc.SplitAssignmentRequest decoded =
                            TaskRpc.decodeSplitAssignmentRequest(request);
                    retryOnTaskContext(
                            server, decoded.getTaskLocation(), () -> assignSplits(server, decoded));
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.REQUEST_SPLIT,
                request -> {
                    TaskRpc.RequestSplitRequest decoded =
                            TaskRpc.decodeRequestSplitRequest(request);
                    retryOnTaskContext(
                            server,
                            decoded.getEnumeratorTask(),
                            () -> requestSplit(server, decoded));
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.RESTORED_SPLIT,
                request -> {
                    TaskRpc.RestoredSplitRequest decoded =
                            TaskRpc.decodeRestoredSplitRequest(request);
                    retryOnTaskContext(
                            server,
                            decoded.getTaskLocation(),
                            () -> restoredSplits(server, decoded));
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.SINK_REGISTER,
                request -> {
                    TaskRpc.SinkRegisterRequest decoded =
                            TaskRpc.decodeSinkRegisterRequest(request);
                    RetryUtils.retryWithException(
                            () -> {
                                SinkAggregatedCommitterTask<?, ?> task =
                                        server.getTaskExecutionService()
                                                .getTask(decoded.getCommitterTask());
                                task.receivedWriterRegister(
                                        decoded.getWriterTask(), decoded.getCallerAddress());
                                return null;
                            },
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    e ->
                                            e instanceof TaskGroupContextNotFoundException
                                                    || e instanceof NullPointerException,
                                    Constant.OPERATION_RETRY_SLEEP));
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.SOURCE_REGISTER,
                request -> {
                    TaskRpc.SourceRegisterRequest decoded =
                            TaskRpc.decodeSourceRegisterRequest(request);
                    TaskLocation enumerator = decoded.getEnumeratorTask();
                    RetryUtils.retryWithException(
                            () -> {
                                ClassLoader classLoader =
                                        server.getTaskExecutionService()
                                                .getExecutionContext(
                                                        enumerator.getTaskGroupLocation())
                                                .getClassLoader(enumerator.getTaskID());
                                ClassLoader oldClassLoader =
                                        Thread.currentThread().getContextClassLoader();
                                SourceSplitEnumeratorTask<?> task =
                                        server.getTaskExecutionService().getTask(enumerator);
                                task.getExecutionContext()
                                        .getTaskExecutionService()
                                        .asyncExecuteFunction(
                                                enumerator.getTaskGroupLocation(),
                                                () -> {
                                                    try {
                                                        Thread.currentThread()
                                                                .setContextClassLoader(classLoader);
                                                        task.receivedReader(
                                                                decoded.getReaderTask(),
                                                                decoded.getCallerAddress());
                                                    } catch (Exception e) {
                                                        task.getExecutionContext()
                                                                .sendToMaster(
                                                                        new CheckpointErrorReportOperation(
                                                                                enumerator, e));
                                                    } finally {
                                                        Thread.currentThread()
                                                                .setContextClassLoader(
                                                                        oldClassLoader);
                                                    }
                                                });
                                return null;
                            },
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    exception ->
                                            exception instanceof TaskGroupContextNotFoundException
                                                    && !server.taskIsEnded(
                                                            enumerator.getTaskGroupLocation()),
                                    Constant.OPERATION_RETRY_SLEEP));
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.CLEAN_LOG,
                request -> {
                    long jobId = TaskRpc.decodeJobIdRequest(request);
                    TaskLogManagerService logManager = server.getTaskLogManagerService();
                    if (logManager != null) {
                        logManager.clean(jobId);
                    }
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.NOTIFY_TASK_START,
                request -> {
                    TaskLocation location = TaskRpc.decodeTaskLocationRequest(request);
                    RetryUtils.retryWithException(
                            () -> {
                                AbstractTask task =
                                        server.getTaskExecutionService().getTask(location);
                                task.startCall();
                                return null;
                            },
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    exception ->
                                            exception instanceof TaskGroupContextNotFoundException
                                                    || exception instanceof NullPointerException
                                                            && !server.taskIsEnded(
                                                                    location
                                                                            .getTaskGroupLocation()),
                                    Constant.OPERATION_RETRY_SLEEP));
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.SEND_CONNECTOR_JAR,
                request -> {
                    TaskRpc.ConnectorJarRequest decoded =
                            TaskRpc.decodeConnectorJarRequest(request);
                    if (server.getTaskExecutionService() != null) {
                        server.getTaskExecutionService()
                                .getServerConnectorPackageClient()
                                .storageConnectorJarFile(
                                        decoded.getConnectorJar().getData(),
                                        decoded.getIdentifier());
                    }
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.DELETE_CONNECTOR_JAR,
                request -> {
                    ConnectorJarIdentifier identifier =
                            TaskRpc.decodeDeleteConnectorJarRequest(request);
                    if (server.getTaskExecutionService() != null) {
                        server.getTaskExecutionService()
                                .getServerConnectorPackageClient()
                                .deleteConnectorJar(identifier);
                    }
                    return TaskRpc.encodeEmptyResponse();
                });
        registry.register(
                TaskRpc.NOTIFY_TASK_RESTORE,
                request -> {
                    TaskRpc.TaskRestoreRequest decoded = TaskRpc.decodeTaskRestoreRequest(request);
                    TaskLocation location = decoded.getTaskLocation();
                    RetryUtils.retryWithException(
                            () -> {
                                log.debug("notify task restore {}", location);
                                TaskGroupContext groupContext =
                                        server.getTaskExecutionService()
                                                .getExecutionContext(
                                                        location.getTaskGroupLocation());
                                Task task =
                                        groupContext.getTaskGroup().getTask(location.getTaskID());
                                try {
                                    ClassLoader classLoader =
                                            Thread.currentThread().getContextClassLoader();
                                    task.getExecutionContext()
                                            .getTaskExecutionService()
                                            .asyncExecuteFunction(
                                                    location.getTaskGroupLocation(),
                                                    () -> {
                                                        Thread.currentThread()
                                                                .setContextClassLoader(
                                                                        groupContext.getClassLoader(
                                                                                task.getTaskID()));
                                                        try {
                                                            log.debug(
                                                                    "restore task state {}",
                                                                    decoded.getStates());
                                                            task.restoreState(decoded.getStates());
                                                            log.debug(
                                                                    "restore task state finished {}",
                                                                    decoded.getStates());
                                                        } catch (Throwable e) {
                                                            task.getExecutionContext()
                                                                    .sendToMaster(
                                                                            new CheckpointErrorReportOperation(
                                                                                    location, e));
                                                        } finally {
                                                            Thread.currentThread()
                                                                    .setContextClassLoader(
                                                                            classLoader);
                                                        }
                                                    });
                                } catch (Exception e) {
                                    throw new SeaTunnelException(e);
                                }
                                return null;
                            },
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    exception ->
                                            exception instanceof TaskGroupContextNotFoundException
                                                    && !server.taskIsEnded(
                                                            location.getTaskGroupLocation()),
                                    Constant.OPERATION_RETRY_SLEEP));
                    return TaskRpc.encodeEmptyResponse();
                });
    }

    /**
     * Removes the task-group methods from one node.
     *
     * @param registry transport-neutral registry of the node
     */
    public static void unregister(RpcRegistry registry) {
        registry.unregister(TaskRpc.TASK_GROUP_EXECUTING);
        registry.unregister(TaskRpc.TASK_STATUS_UPDATE);
        registry.unregister(TaskRpc.CANCEL_TASK_GROUP);
        registry.unregister(TaskRpc.CLEAN_TASK_GROUP_CONTEXT);
        registry.unregister(TaskRpc.TASK_GROUP_ADDRESS);
        registry.unregister(TaskRpc.CLOSE_READER);
        registry.unregister(TaskRpc.SOURCE_NO_MORE_ELEMENT);
        registry.unregister(TaskRpc.SOURCE_READER_EVENT);
        registry.unregister(TaskRpc.SOURCE_ENUMERATOR_EVENT);
        registry.unregister(TaskRpc.ASSIGN_SPLIT);
        registry.unregister(TaskRpc.REQUEST_SPLIT);
        registry.unregister(TaskRpc.RESTORED_SPLIT);
        registry.unregister(TaskRpc.SINK_REGISTER);
        registry.unregister(TaskRpc.SOURCE_REGISTER);
        registry.unregister(TaskRpc.CLEAN_LOG);
        registry.unregister(TaskRpc.NOTIFY_TASK_START);
        registry.unregister(TaskRpc.SEND_CONNECTOR_JAR);
        registry.unregister(TaskRpc.DELETE_CONNECTOR_JAR);
        registry.unregister(TaskRpc.DEPLOY_TASK);
        registry.unregister(TaskRpc.COLLECT_JOB_METRICS);
        registry.unregister(TaskRpc.COLLECT_TASK_GROUP_METRICS);
        registry.unregister(TaskRpc.NOTIFY_TASK_RESTORE);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void assignSplits(EngineRpcTarget server, TaskRpc.SplitAssignmentRequest request)
            throws Exception {
        TaskLocation location = request.getTaskLocation();
        SourceSeaTunnelTask task = server.getTaskExecutionService().getTask(location);
        ClassLoader taskClassLoader =
                server.getTaskExecutionService()
                        .getExecutionContext(location.getTaskGroupLocation())
                        .getClassLoader(task.getTaskID());
        ClassLoader mainClassLoader = Thread.currentThread().getContextClassLoader();
        List<SourceSplit> deserializeSplits = new ArrayList<>();
        try {
            Thread.currentThread().setContextClassLoader(taskClassLoader);
            for (byte[] split : request.getSplits()) {
                deserializeSplits.add((SourceSplit) task.getSplitSerializer().deserialize(split));
            }
        } finally {
            Thread.currentThread().setContextClassLoader(mainClassLoader);
        }
        task.receivedSourceSplit(deserializeSplits);
    }

    private static void requestSplit(EngineRpcTarget server, TaskRpc.RequestSplitRequest request)
            throws Exception {
        TaskLocation enumerator = request.getEnumeratorTask();
        ClassLoader classLoader =
                server.getTaskExecutionService()
                        .getExecutionContext(enumerator.getTaskGroupLocation())
                        .getClassLoader(request.getTaskLocation().getTaskID());
        ClassLoader oldClassLoader = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(classLoader);
        SourceSplitEnumeratorTask<?> task = server.getTaskExecutionService().getTask(enumerator);
        task.requestSplit(request.getTaskLocation().getTaskIndex());
        Thread.currentThread().setContextClassLoader(oldClassLoader);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void restoredSplits(EngineRpcTarget server, TaskRpc.RestoredSplitRequest request)
            throws Exception {
        TaskLocation location = request.getTaskLocation();
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        SourceSplitEnumeratorTask task = taskExecutionService.getTask(location);
        ClassLoader taskClassLoader =
                taskExecutionService
                        .getExecutionContext(location.getTaskGroupLocation())
                        .getClassLoader(task.getTaskID());
        ClassLoader mainClassLoader = Thread.currentThread().getContextClassLoader();
        List<SourceSplit> deserializeSplits = new ArrayList<>();
        try {
            Thread.currentThread().setContextClassLoader(taskClassLoader);
            for (byte[] split : request.getSplits()) {
                deserializeSplits.add((SourceSplit) task.getSplitSerializer().deserialize(split));
            }
            task.addSplitsBack(deserializeSplits, request.getSubtaskIndex());
        } finally {
            Thread.currentThread().setContextClassLoader(mainClassLoader);
        }
    }

    private static void retryOnTaskContext(
            EngineRpcTarget server, TaskLocation location, TaskAction action) throws Exception {
        RetryUtils.retryWithException(
                () -> {
                    action.run();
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
        void run() throws Exception;
    }

    private static boolean isExecuting(EngineRpcTarget server, TaskGroupLocation location) {
        try {
            return server.getTaskExecutionService().getActiveExecutionContext(location) != null;
        } catch (TaskGroupContextNotFoundException e) {
            return false;
        }
    }
}
