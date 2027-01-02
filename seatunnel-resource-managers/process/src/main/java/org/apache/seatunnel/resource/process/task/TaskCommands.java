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

import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcCommand;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.task.message.CounterUpdate;
import org.apache.seatunnel.resource.process.task.message.FinalBarrierRequest;
import org.apache.seatunnel.resource.process.task.message.OperationCall;
import org.apache.seatunnel.resource.process.task.message.TaskAttemptId;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;
import org.apache.seatunnel.resource.process.task.message.TaskStatusReport;

/**
 * Wire contracts shared by the worker and its executor. The command determines the request and
 * reply types at both call sites. Only forwarded Hazelcast operations have a dynamic result.
 */
public final class TaskCommands {
    private TaskCommands() {}

    // Worker-to-executor lifecycle and task control.
    /** Start the task service once and echo the bound job ID for the worker to verify. */
    public static final IpcCommand<Long, Long> READY =
            IpcCommand.single(IpcMessage.READY, Long.class, Long.class);
    /** Request shutdown without a payload. Only process exit releases the reservation. */
    public static final IpcCommand<Void, Void> SHUTDOWN =
            IpcCommand.signal(IpcMessage.SHUTDOWN, Void.class);
    /** Deploy the specified execution attempt and return its deployment outcome. */
    public static final IpcCommand<TaskGroupImmutableInformation, TaskDeployState> DEPLOY =
            IpcCommand.single(
                    IpcMessage.DEPLOY, TaskGroupImmutableInformation.class, TaskDeployState.class);
    /** Cancel the group only if its execution ID still matches the requested attempt. */
    public static final IpcCommand<TaskAttemptId, Void> CANCEL =
            new IpcCommand<>(
                    IpcMessage.CANCEL, TaskAttemptId::writeTo, TaskAttemptId::readFrom, Void.class);
    /** Discard local state belonging to the specified group and execution ID. */
    public static final IpcCommand<TaskAttemptId, Void> CLEAN =
            new IpcCommand<>(
                    IpcMessage.CLEAN, TaskAttemptId::writeTo, TaskAttemptId::readFrom, Void.class);
    /** Run the operation with the original caller address and return its result. */
    public static final IpcCommand<OperationCall, Object> INVOKE =
            new IpcCommand<>(
                    IpcMessage.INVOKE,
                    OperationCall::writeTo,
                    OperationCall::readFrom,
                    Object.class);
    /** Execute a checkpoint callback with its original caller and return the operation result. */
    public static final IpcCommand<OperationCall, Object> CHECKPOINT_CALLBACK =
            new IpcCommand<>(
                    IpcMessage.CHECKPOINT_CALLBACK,
                    OperationCall::writeTo,
                    OperationCall::readFrom,
                    Object.class);

    // Executor-to-worker calls and reports.
    /** Return whether the worker still owns the active task groups for this executor. */
    public static final IpcCommand<Void, Boolean> LEASE =
            IpcCommand.signal(IpcMessage.LEASE, Boolean.class);
    /** Invoke the current master through the parent member and return its response. */
    public static final IpcCommand<TracingOperation, Object> MASTER =
            IpcCommand.single(IpcMessage.MASTER, TracingOperation.class, Object.class);
    /** Forward a checkpoint request to the master independently of ordinary task calls. */
    public static final IpcCommand<TracingOperation, Object> CHECKPOINT_MASTER =
            IpcCommand.single(IpcMessage.CHECKPOINT_MASTER, TracingOperation.class, Object.class);
    /** Invoke the addressed worker, including the local member, and return its response. */
    public static final IpcCommand<OperationCall, Object> MEMBER =
            new IpcCommand<>(
                    IpcMessage.MEMBER,
                    OperationCall::writeTo,
                    OperationCall::readFrom,
                    Object.class);
    /**
     * Report the group state with its execution ID so a late report cannot finish a newer attempt.
     */
    public static final IpcCommand<TaskStatusReport, Void> STATUS =
            new IpcCommand<>(
                    IpcMessage.STATUS,
                    TaskStatusReport::writeTo,
                    TaskStatusReport::readFrom,
                    Void.class);
    /** Publish a task event through the parent event service. */
    public static final IpcCommand<Event, Void> EVENT =
            IpcCommand.single(IpcMessage.EVENT, Event.class, Void.class);
    /**
     * Deliver the last group sample before terminal status even if periodic reports are
     * backpressured.
     */
    public static final IpcCommand<TaskMetricsReport, Void> FINAL_METRICS =
            new IpcCommand<>(
                    IpcMessage.FINAL_METRICS,
                    TaskMetricsReport::writeTo,
                    TaskMetricsReport::readFrom,
                    Void.class);

    /** Refresh the parent metrics cache with a periodic report. */
    public static final IpcCommand<TaskMetricsReport, Void> REPORT =
            new IpcCommand<>(
                    IpcMessage.REPORT,
                    TaskMetricsReport::writeTo,
                    TaskMetricsReport::readFrom,
                    Void.class);
    /** Return whether the specified task group has ended according to the parent. */
    public static final IpcCommand<TaskGroupLocation, Boolean> ENDED =
            IpcCommand.single(IpcMessage.ENDED, TaskGroupLocation.class, Boolean.class);

    /** Check the execution and barrier timestamp before preparing the final transaction. */
    public static final IpcCommand<FinalBarrierRequest, Boolean> FINAL_BARRIER =
            new IpcCommand<>(
                    IpcMessage.FINAL_BARRIER,
                    FinalBarrierRequest::writeTo,
                    FinalBarrierRequest::readFrom,
                    Boolean.class);

    // State owned by the parent and accessed through the task context.
    /** Read the stored snapshot for a task in this job, or an empty metrics context. */
    public static final IpcCommand<TaskLocation, SeaTunnelMetricsContext> METRICS =
            IpcCommand.single(
                    IpcMessage.METRICS, TaskLocation.class, SeaTunnelMetricsContext.class);
    /** Set the initial value only if the counter is absent and report whether it was created. */
    public static final IpcCommand<CounterUpdate, Boolean> INITIALIZE =
            new IpcCommand<>(
                    IpcMessage.INITIALIZE,
                    CounterUpdate::writeTo,
                    CounterUpdate::readFrom,
                    Boolean.class);
    /** Return the current count for a key in this job. */
    public static final IpcCommand<String, Long> GET =
            IpcCommand.single(IpcMessage.GET, String.class, Long.class);
    /** Add the supplied delta atomically and return the updated count. */
    public static final IpcCommand<CounterUpdate, Long> ADD =
            new IpcCommand<>(
                    IpcMessage.ADD, CounterUpdate::writeTo, CounterUpdate::readFrom, Long.class);
    /** Store the supplied count for the job-scoped key. */
    public static final IpcCommand<CounterUpdate, Void> SET =
            new IpcCommand<>(
                    IpcMessage.SET, CounterUpdate::writeTo, CounterUpdate::readFrom, Void.class);
    /** Delete the specified counter from the parent store. */
    public static final IpcCommand<String, Void> REMOVE =
            IpcCommand.single(IpcMessage.REMOVE, String.class, Void.class);
}
