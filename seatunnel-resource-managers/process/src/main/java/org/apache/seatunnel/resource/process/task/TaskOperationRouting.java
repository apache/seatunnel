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

package org.apache.seatunnel.resource.process.task;

import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeAfterCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeBeforeCheckpointOperation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.CloseRequestOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkRegisterOperation;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RequestSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceNoMoreElementOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcCommand;
import org.apache.seatunnel.resource.process.task.message.OperationCall;

import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.Set;

/** Resolve recipients from operation payloads and restrict each executor to its own job. */
public final class TaskOperationRouting {
    private static final Set<Class<? extends TaskOperation>> CHECKPOINT_CALLBACKS =
            Set.of(
                    NotifyTaskRestoreOperation.class,
                    NotifyTaskStartOperation.class,
                    CheckpointFinishedOperation.class,
                    CheckpointEndOperation.class);

    private TaskOperationRouting() {}

    /**
     * Route startup and completion callbacks through the bounded checkpoint queue. Leave normal
     * handlers free for nested task calls, including calls back into the same worker.
     *
     * @param operation operation addressed to a task in the executor
     * @return the command for both remote and local worker calls
     */
    public static IpcCommand<OperationCall, Object> workerCommand(Operation operation) {
        if (CHECKPOINT_CALLBACKS.contains(operation.getClass())) {
            return TaskCommands.CHECKPOINT_CALLBACK;
        }
        return TaskCommands.INVOKE;
    }

    /**
     * Allows only the concrete master operations used by the task runtime. Job ownership is read
     * from the operation payload, independently of tracing metadata.
     *
     * @param operation deserialized call from the child
     * @param jobId job assigned to this connection
     * @return whether this worker can forward the operation to the master
     */
    public static boolean permitsMasterOperation(Operation operation, long jobId) {
        Class<?> type = operation.getClass();
        if (type == TaskAcknowledgeOperation.class) {
            return ((TaskAcknowledgeOperation) operation).getTaskLocation().getJobId() == jobId;
        }
        if (type == TaskReportStatusOperation.class) {
            return ((TaskReportStatusOperation) operation).getLocation().getJobId() == jobId;
        }
        if (type == CheckpointErrorReportOperation.class) {
            return ((CheckpointErrorReportOperation) operation).getTaskLocation().getJobId()
                    == jobId;
        }
        if (type == TriggerSchemaChangeAfterCheckpointOperation.class) {
            return ((TriggerSchemaChangeAfterCheckpointOperation) operation)
                            .getTaskLocation()
                            .getJobId()
                    == jobId;
        }
        if (type == TriggerSchemaChangeBeforeCheckpointOperation.class) {
            return ((TriggerSchemaChangeBeforeCheckpointOperation) operation)
                            .getTaskLocation()
                            .getJobId()
                    == jobId;
        }
        if (type == GetTaskGroupAddressOperation.class) {
            return ((GetTaskGroupAddressOperation) operation).getTaskLocation().getJobId() == jobId;
        }
        if (type == CloseIdleReaderOperation.class) {
            CloseIdleReaderOperation close = (CloseIdleReaderOperation) operation;
            return close.getJobId() == jobId && close.getTaskLocation().getJobId() == jobId;
        }
        if (type == LastCheckpointNotifyOperation.class) {
            LastCheckpointNotifyOperation notify = (LastCheckpointNotifyOperation) operation;
            return notify.getJobId() == jobId && notify.getTaskLocation().getJobId() == jobId;
        }
        return false;
    }

    /**
     * Resolves the actual recipient. For example, a source registration originates at a reader but
     * targets its enumerator.
     *
     * @param operation operation received by the worker
     * @return target task, or {@code null} for an operation handled by the parent
     */
    public static TaskLocation workerTarget(Operation operation) {
        if (operation instanceof TaskOperation
                && !(operation instanceof CheckpointErrorReportOperation)) {
            return ((TaskOperation) operation).getTaskLocation();
        }
        if (operation instanceof CloseRequestOperation) {
            return ((CloseRequestOperation) operation).getReaderLocation();
        }
        if (operation instanceof SinkRegisterOperation) {
            return ((SinkRegisterOperation) operation).getCommitterTaskID();
        }
        if (operation instanceof SourceRegisterOperation) {
            return ((SourceRegisterOperation) operation).getEnumeratorTaskID();
        }
        if (operation instanceof AssignSplitOperation) {
            return ((AssignSplitOperation<?>) operation).getTaskID();
        }
        if (operation instanceof SourceNoMoreElementOperation) {
            return ((SourceNoMoreElementOperation) operation).getEnumeratorTaskID();
        }
        if (operation instanceof RequestSplitOperation) {
            return ((RequestSplitOperation) operation).getEnumeratorTaskID();
        }
        return null;
    }

    /** Checks the receiving task's job before forwarding an operation across a process boundary. */
    public static boolean targetsJob(Operation operation, long jobId) {
        TaskLocation target = workerTarget(operation);
        return target != null && target.getJobId() == jobId;
    }
}
