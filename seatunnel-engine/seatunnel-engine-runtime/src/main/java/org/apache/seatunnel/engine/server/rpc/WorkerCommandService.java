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

import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.common.utils.function.ConsumerWithException;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.protocol.WorkerCommandProtocol;
import org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.Command;
import org.apache.seatunnel.engine.protocol.WorkerMetricsProtocol;
import org.apache.seatunnel.engine.rpc.MemberRpcCaller;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.JobCheckpointManager;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import lombok.extern.slf4j.Slf4j;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.ProtocolException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.readBarrier;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.readBlobs;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.readEndpoint;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.readGroup;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.readStates;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.readTask;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.writeEndpoint;

/** Decodes an entire request before invoking its coordinator or worker callback. */
@Slf4j
final class WorkerCommandService {
    private static final EnumSet<Command> COORDINATOR_CHECKPOINTS =
            EnumSet.of(
                    Command.START, Command.RESTORE, Command.TRIGGER, Command.COMPLETE, Command.END);
    private static final MemberRpcFrame.Writer EMPTY = out -> {};
    private final EngineMember member;

    WorkerCommandService(EngineMember member) {
        this.member = member;
    }

    byte[] execute(byte[] bytes) throws Exception {
        MemberRpcFrame.Reader frame = MemberRpcFrame.open(bytes, WorkerCommandProtocol.MAGIC);
        Command command = Command.fromId(frame.command());
        if (COORDINATOR_CHECKPOINTS.contains(command)) {
            MemberRpcCaller.requireCoordinator(member.getClusterBackend());
        }
        Callable<MemberRpcFrame.Writer> action = decode(command, frame.input());
        frame.end();
        return MemberRpcFrame.encode(WorkerCommandProtocol.MAGIC, command.id, action.call());
    }

    private Callable<MemberRpcFrame.Writer> decode(Command command, DataInputStream in)
            throws IOException {
        switch (command) {
            case TASK_ENDED:
                {
                    TaskGroupLocation group = readGroup(in);
                    return () -> {
                        requireIndependentStateOwner();
                        boolean ended = TaskGroupQueryService.isEnded(member, group);
                        return out -> out.writeBoolean(ended);
                    };
                }
            case ERROR_COUNTER_INITIALIZE:
            case ERROR_COUNTER_GET:
            case ERROR_COUNTER_ADD:
            case ERROR_COUNTER_SET:
            case ERROR_COUNTER_REMOVE:
                return CoordinatorErrorCounters.decode(
                        command,
                        in,
                        () -> {
                            requireIndependentStateOwner();
                            return member.getEngineContext()
                                    .getStateStores()
                                    .authoritative()
                                    .errorHandlerCounterStore();
                        });
            case ADDRESS:
                {
                    TaskGroupLocation group = readGroup(in);
                    return () -> {
                        MemberEndpoint endpoint = TaskGroupQueryService.address(member, group);
                        return out -> {
                            out.writeBoolean(endpoint != null);
                            if (endpoint != null) {
                                writeEndpoint(out, endpoint);
                            }
                        };
                    };
                }
            case EXECUTION_STATE:
                {
                    TaskGroupLocation group = readGroup(in);
                    ExecutionState state = ExecutionState.valueOf(in.readUTF());
                    String message =
                            in.readBoolean()
                                    ? new String(
                                            MemberRpcFrame.readBytes(in), StandardCharsets.UTF_8)
                                    : null;
                    return () -> {
                        member.getCoordinatorService()
                                .reportTaskExecutionState(
                                        new TaskExecutionState(group, state, message));
                        return EMPTY;
                    };
                }
            case REPORT_METRICS:
                {
                    int count =
                            WorkerCommandProtocol.readCount(
                                    in, WorkerCommandProtocol.TASK_IDENTITY_BYTES + 1);
                    Map<TaskLocation, SeaTunnelMetricsContext> metrics = new HashMap<>();
                    for (int i = 0; i < count; i++) {
                        metrics.put(readTask(in), WorkerMetricsProtocol.read(in));
                    }
                    return () -> {
                        member.updateMetrics(metrics);
                        return EMPTY;
                    };
                }
            default:
                return decodeTask(command, readTask(in), in);
        }
    }

    private void requireIndependentStateOwner() {
        if (member.getSeaTunnelConfig().getEngineConfig().usesNativeMemberServices()
                || !member.getClusterBackend().isLocalCoordinator()) {
            throw member.getClusterBackend()
                    .coordinatorUnavailable(
                            "Independent control state must be accessed at its elected owner");
        }
    }

    private Callable<MemberRpcFrame.Writer> decodeTask(
            Command command, TaskLocation task, DataInputStream in) throws IOException {
        switch (command) {
            case READ_METRICS:
                return () -> {
                    SeaTunnelMetricsContext context = member.readLocalTaskMetrics(task);
                    return out -> WorkerMetricsProtocol.write(out, context);
                };
            case TASK_STATUS:
                {
                    SeaTunnelTaskState state = SeaTunnelTaskState.valueOf(in.readUTF());
                    return () -> {
                        RetryUtils.retryWithException(
                                () -> {
                                    checkpoints(task.getJobId()).reportedTask(task, state);
                                    return null;
                                },
                                new RetryUtils.RetryMaterial(
                                        EngineConfig.OPERATION_RETRY_TIME,
                                        true,
                                        error -> true,
                                        EngineConfig.OPERATION_RETRY_SLEEP));
                        return EMPTY;
                    };
                }
            case ACK_CHECKPOINT:
                {
                    CheckpointBarrier barrier = readBarrier(in);
                    List<ActionSubtaskState> states = readStates(in);
                    return () -> {
                        checkpoints(task.getJobId()).acknowledgeTask(task, barrier, states);
                        return EMPTY;
                    };
                }
            case LAST_CHECKPOINT:
                {
                    long job = in.readLong();
                    return () -> {
                        checkpoints(job).readyToClose(task);
                        return EMPTY;
                    };
                }
            case CLOSE_IDLE:
                {
                    long job = in.readLong();
                    return () -> {
                        checkpoints(job).readyToCloseIdleTask(task);
                        return EMPTY;
                    };
                }
            case SCHEMA_BEFORE:
                return () -> {
                    checkpoints(task.getJobId()).triggerSchemaChangeBeforeCheckpoint(task);
                    return EMPTY;
                };
            case SCHEMA_AFTER:
                return () -> {
                    checkpoints(task.getJobId()).triggerSchemaChangeAfterCheckpoint(task);
                    return EMPTY;
                };
            case CHECKPOINT_ERROR:
                {
                    String message =
                            new String(MemberRpcFrame.readBytes(in), StandardCharsets.UTF_8);
                    return () -> {
                        checkpoints(task.getJobId()).reportCheckpointErrorFromTask(task, message);
                        return EMPTY;
                    };
                }
            case START:
                return () -> {
                    TaskCommandService.start(member, task);
                    return EMPTY;
                };
            case RESTORE:
                {
                    List<ActionSubtaskState> states = readStates(in);
                    return () -> withTask(task, true, target -> target.restoreState(states));
                }
            case DELIVER_BARRIER:
            case TRIGGER:
                {
                    CheckpointBarrier barrier = readBarrier(in);
                    return () -> withTask(task, true, target -> target.triggerBarrier(barrier));
                }
            case COMPLETE:
                {
                    long id = in.readLong();
                    return () -> {
                        TaskCommandService.finished(member, task, id, true);
                        return EMPTY;
                    };
                }
            case END:
                {
                    long id = in.readLong();
                    return () -> {
                        TaskCommandService.ended(member, task, id);
                        return EMPTY;
                    };
                }
            case ASSIGN_SPLITS:
                {
                    List<byte[]> splits = readBlobs(in);
                    return () ->
                            withTask(
                                    task,
                                    false,
                                    target -> assign((SourceSeaTunnelTask<?, ?>) target, splits));
                }
            case REGISTER_READER:
                {
                    TaskLocation reader = readTask(in);
                    MemberEndpoint address = readEndpoint(in);
                    return () ->
                            withTask(
                                    task,
                                    true,
                                    target ->
                                            ((SourceSplitEnumeratorTask<?>) target)
                                                    .registerReaderAt(reader, address));
                }
            case REQUEST_SPLIT:
                {
                    TaskLocation reader = readTask(in);
                    return () ->
                            withTask(
                                    task,
                                    false,
                                    target ->
                                            ((SourceSplitEnumeratorTask<?>) target)
                                                    .requestSplit(reader.getTaskIndex()));
                }
            case READER_FINISHED:
                {
                    TaskLocation reader = readTask(in);
                    return () ->
                            withTask(
                                    task,
                                    false,
                                    target ->
                                            ((SourceSplitEnumeratorTask<?>) target)
                                                    .readerFinished(reader));
                }
            case RESTORE_SPLITS:
                {
                    List<byte[]> splits = readBlobs(in);
                    int index = in.readInt();
                    return () ->
                            withTask(
                                    task,
                                    false,
                                    target ->
                                            restoreSplits(
                                                    (SourceSplitEnumeratorTask<?>) target,
                                                    splits,
                                                    index));
                }
            case ENUMERATOR_EVENT:
            case READER_EVENT:
                {
                    TaskLocation sender = readTask(in);
                    String eventType = in.readUTF();
                    byte[] event = MemberRpcFrame.readBytes(in);
                    return () ->
                            withTask(
                                    task,
                                    false,
                                    target -> {
                                        SourceEvent decoded =
                                                SourceEventPayload.read(
                                                        eventType,
                                                        event,
                                                        Thread.currentThread()
                                                                .getContextClassLoader());
                                        if (command == Command.ENUMERATOR_EVENT) {
                                            ((SourceSeaTunnelTask<?, ?>) target)
                                                    .receivedSourceEvent(decoded);
                                        } else {
                                            ((SourceSplitEnumeratorTask<?>) target)
                                                    .handleSourceEvent(
                                                            sender.getTaskIndex(), decoded);
                                        }
                                    });
                }
            case REGISTER_WRITER:
                {
                    TaskLocation writer = readTask(in);
                    MemberEndpoint address = readEndpoint(in);
                    return () ->
                            withTask(
                                    task,
                                    false,
                                    target ->
                                            ((SinkAggregatedCommitterTask<?, ?>) target)
                                                    .registerWriterAt(writer, address));
                }
            case PREPARE_COMMIT:
                {
                    CheckpointBarrier barrier = readBarrier(in);
                    byte[] info = in.readBoolean() ? MemberRpcFrame.readBytes(in) : null;
                    return () ->
                            withTask(
                                    task,
                                    false,
                                    target ->
                                            prepareCommit(
                                                    (SinkAggregatedCommitterTask<?, ?>) target,
                                                    barrier,
                                                    info));
                }
            default:
                throw new ProtocolException("Unsupported task command " + command);
        }
    }

    private JobCheckpointManager checkpoints(long job) {
        return member.getCoordinatorService().getJobMaster(job).getCheckpointManager();
    }

    private static <T extends SourceSplit> void assign(
            SourceSeaTunnelTask<?, T> source, List<byte[]> payloads) throws Exception {
        List<T> splits = new ArrayList<>(payloads.size());
        for (byte[] payload : payloads) {
            splits.add(source.getSplitSerializer().deserialize(payload));
        }
        source.receivedSourceSplit(splits);
    }

    private static <T extends SourceSplit> void restoreSplits(
            SourceSplitEnumeratorTask<T> enumerator, List<byte[]> payloads, int index)
            throws Exception {
        List<T> splits = new ArrayList<>(payloads.size());
        for (byte[] payload : payloads) {
            splits.add(enumerator.getSplitSerializer().deserialize(payload));
        }
        enumerator.addSplitsBack(splits, index);
    }

    private static <T> void prepareCommit(
            SinkAggregatedCommitterTask<T, ?> committer, CheckpointBarrier barrier, byte[] info)
            throws Exception {
        if (info != null) {
            committer.receivedWriterCommitInfo(
                    barrier.getId(), committer.getCommitInfoSerializer().deserialize(info));
        }
        committer.triggerBarrier(barrier);
    }

    private MemberRpcFrame.Writer withTask(
            TaskLocation location, boolean asynchronous, ConsumerWithException<Task> callback)
            throws Exception {
        // A retry is safe only while waiting for the deployment, before any plugin callback runs.
        TaskGroupContext context =
                RetryUtils.retryWithException(
                        () ->
                                member.getTaskExecutionService()
                                        .getExecutionContext(location.getTaskGroupLocation()),
                        new RetryUtils.RetryMaterial(
                                EngineConfig.OPERATION_RETRY_TIME,
                                true,
                                error ->
                                        error instanceof TaskGroupContextNotFoundException
                                                && !member.taskIsEnded(
                                                        location.getTaskGroupLocation()),
                                EngineConfig.OPERATION_RETRY_SLEEP));
        Task task = context.getTaskGroup().getTask(location.getTaskID());
        ClassLoader loader = context.getClassLoader(task.getTaskID());
        if (asynchronous) {
            member.getTaskExecutionService()
                    .asyncExecuteFunction(
                            location.getTaskGroupLocation(),
                            () -> {
                                try {
                                    invoke(task, loader, callback);
                                } catch (Throwable error) {
                                    member.getMemberGateways()
                                            .workerTaskGateway()
                                            .reportCheckpointError(location, error)
                                            .whenComplete(
                                                    (ignored, failure) -> {
                                                        if (failure != null) {
                                                            log.warn(
                                                                    "Could not report task callback failure for {}",
                                                                    location,
                                                                    failure);
                                                        }
                                                    });
                                }
                            });
        } else {
            invoke(task, loader, callback);
        }
        return EMPTY;
    }

    private static void invoke(Task task, ClassLoader loader, ConsumerWithException<Task> callback)
            throws Exception {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        try {
            thread.setContextClassLoader(loader);
            callback.accept(task);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }
}
