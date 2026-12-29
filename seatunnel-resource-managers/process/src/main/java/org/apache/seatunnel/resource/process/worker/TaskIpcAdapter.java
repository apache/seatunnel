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

package org.apache.seatunnel.resource.process.worker;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.resource.process.client.TaskExecutorProcess;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.task.TaskCommands;
import org.apache.seatunnel.resource.process.task.message.OperationCall;
import org.apache.seatunnel.resource.process.task.message.TaskAttemptId;

/**
 * Bridges one job's local executor and its parent. All cluster traffic uses existing engine
 * operations. The caller address is preserved for registration and nested split callbacks.
 */
public final class TaskIpcAdapter {
    private final long jobId;
    private final JobProcessChannel channel;
    private final WorkerChannelInitializer initializer;

    public TaskIpcAdapter(
            long jobId,
            SeaTunnelServer server,
            TaskExecutorProcess worker,
            TaskIpcListener listener) {
        this.jobId = jobId;
        this.channel = worker.getChannel();
        this.initializer = new WorkerChannelInitializer(jobId, server, worker, listener);
    }

    /**
     * Starts the parent pipeline and waits for the child to acknowledge the assigned job ID. The
     * manager publishes this adapter only after that acknowledgement.
     */
    public void start() {
        channel.start(initializer);
        if (channel.request(TaskCommands.READY, jobId).join() != jobId) {
            channel.close();
            throw new IllegalStateException("Unexpected executor for job " + jobId);
        }
    }

    /**
     * Transfers a task group after its connector jars have been resolved on the worker.
     *
     * @param group immutable deployment for one physical attempt
     * @return deployment result reported by the executor
     */
    public TaskDeployState deploy(TaskGroupImmutableInformation group) {
        return channel.request(TaskCommands.DEPLOY, group).join();
    }

    /**
     * Requests cancellation of the exact execution attempt. The terminal state arrives separately.
     *
     * @param group target group
     * @param executionId attempt that must still own the group
     */
    public void cancel(TaskGroupLocation group, long executionId) {
        channel.request(TaskCommands.CANCEL, new TaskAttemptId(group, executionId)).join();
    }

    /**
     * Waits for acknowledgement that the matching terminal context can be discarded.
     *
     * @param group target group
     * @param executionId completed attempt being cleaned
     */
    public void clean(TaskGroupLocation group, long executionId) {
        channel.request(TaskCommands.CLEAN, new TaskAttemptId(group, executionId)).join();
    }

    /**
     * Forwards a task operation and preserves the cluster caller address. Restore and checkpoint
     * notifications use the checkpoint lane to keep nested calls moving.
     *
     * @param target actual operation recipient
     * @param operation operation originally received by the parent member
     * @throws IllegalArgumentException if the recipient belongs to another job
     */
    public void forward(TaskLocation target, TracingOperation operation) {
        if (target.getJobId() != jobId) {
            throw new IllegalArgumentException("Operation is outside job " + jobId);
        }
        // Restore and start fan out to all subtasks. Share the bounded checkpoint path so a
        // burst of start notifications cannot exhaust the ordinary handlers needed by task RPCs.
        if (operation instanceof NotifyTaskRestoreOperation
                || operation instanceof NotifyTaskStartOperation
                || operation instanceof CheckpointFinishedOperation
                || operation instanceof CheckpointEndOperation) {
            channel.request(
                            TaskCommands.CHECKPOINT_CALLBACK,
                            new OperationCall(operation, operation.getCallerAddress()))
                    .join();
            return;
        }
        channel.request(
                        TaskCommands.INVOKE,
                        new OperationCall(operation, operation.getCallerAddress()))
                .join();
    }
}
