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
import org.apache.seatunnel.api.tracing.MDCContext;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.engine.cluster.rpc.RpcRegistry;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.AbstractTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.telemetry.log.TaskLogManagerService;

import com.hazelcast.cluster.Address;
import lombok.extern.slf4j.Slf4j;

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
     * Registers the task-group methods for one node.
     *
     * @param registry transport-neutral registry of the node
     * @param server server that owns the task execution service
     * @throws IllegalStateException when one of the methods is already registered
     */
    public static void register(RpcRegistry registry, SeaTunnelServer server) {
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
        registry.unregister(TaskRpc.CLEAN_LOG);
        registry.unregister(TaskRpc.NOTIFY_TASK_START);
        registry.unregister(TaskRpc.SEND_CONNECTOR_JAR);
        registry.unregister(TaskRpc.NOTIFY_TASK_RESTORE);
    }

    private static void retryOnTaskContext(
            SeaTunnelServer server, TaskLocation location, TaskAction action) throws Exception {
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

    private static boolean isExecuting(SeaTunnelServer server, TaskGroupLocation location) {
        try {
            return server.getTaskExecutionService().getActiveExecutionContext(location) != null;
        } catch (TaskGroupContextNotFoundException e) {
            return false;
        }
    }
}
