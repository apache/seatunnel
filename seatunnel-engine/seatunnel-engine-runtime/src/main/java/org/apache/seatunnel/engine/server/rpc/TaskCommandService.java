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

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.protocol.TaskCommandProtocol;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.AbstractTask;

import java.util.Objects;

/**
 * Applies engine task commands after the carrier authenticates the sender and pins the recipient.
 */
public final class TaskCommandService {
    private TaskCommandService() {}

    /** Decodes the full frame before dispatch. A successful return acknowledges the command. */
    public static void execute(EngineMember member, byte[] frame) throws Exception {
        TaskCommandProtocol.Request request = TaskCommandProtocol.decode(frame);
        TaskGroupLocation group =
                new TaskGroupLocation(request.jobId, request.pipelineId, request.groupId);
        TaskLocation task = new TaskLocation(group, 0, request.index);
        task.setTaskID(request.taskId);
        switch (request.command) {
            case START_TASK:
                start(member, task);
                break;
            case CHECKPOINT_COMPLETE:
                finished(member, task, request.argument, true);
                break;
            case CHECKPOINT_END:
                ended(member, task, request.argument);
                break;
            case READY_TO_CLOSE:
                member.getCoordinatorService()
                        .getJobMaster(request.argument)
                        .getCheckpointManager()
                        .readyToClose(task);
                break;
            case CLOSE_IDLE_READER:
                member.getCoordinatorService()
                        .getJobMaster(request.argument)
                        .getCheckpointManager()
                        .readyToCloseIdleTask(task);
                break;
            default:
                throw new IllegalArgumentException("Unsupported task command " + request.command);
        }
    }

    /** Waits for task registration before invoking the start callback once. */
    public static void start(EngineMember member, TaskLocation task) throws Exception {
        AbstractTask target =
                RetryUtils.retryWithException(
                        () ->
                                Objects.requireNonNull(
                                        member.getTaskExecutionService().getTask(task)),
                        new RetryUtils.RetryMaterial(
                                EngineConfig.OPERATION_RETRY_TIME,
                                true,
                                error ->
                                        error instanceof TaskGroupContextNotFoundException
                                                || error instanceof NullPointerException
                                                        && !member.taskIsEnded(
                                                                task.getTaskGroupLocation()),
                                EngineConfig.OPERATION_RETRY_SLEEP));
        target.startCall();
    }

    /** Runs the completion or abort callback under the deployed task's class loader. */
    public static void finished(
            EngineMember member, TaskLocation task, long checkpointId, boolean successful) {
        withTask(
                member,
                task,
                (target) -> {
                    if (successful) {
                        target.notifyCheckpointComplete(checkpointId);
                    } else {
                        target.notifyCheckpointAborted(checkpointId);
                    }
                });
    }

    /** Runs the end callback under the deployed task's class loader. */
    public static void ended(EngineMember member, TaskLocation task, long checkpointId) {
        withTask(member, task, target -> target.notifyCheckpointEnd(checkpointId));
    }

    private static void withTask(
            EngineMember member, TaskLocation location, CheckpointCallback callback) {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        try {
            TaskGroupContext context =
                    member.getTaskExecutionService()
                            .getExecutionContext(location.getTaskGroupLocation());
            Task task = context.getTaskGroup().getTask(location.getTaskID());
            thread.setContextClassLoader(context.getClassLoader(location.getTaskID()));
            callback.invoke(task);
        } catch (Exception e) {
            throw new EngineOperationException(ExceptionUtils.getMessage(e));
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    /** Operation to apply to the locally deployed task named in a checkpoint command. */
    private interface CheckpointCallback {
        /**
         * Runs the checkpoint operation against the resolved task and propagates task failures to
         * the caller.
         */
        void invoke(Task task) throws Exception;
    }
}
