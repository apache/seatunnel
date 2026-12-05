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
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.protocol.WorkerCommandProtocol;
import org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.Command;
import org.apache.seatunnel.engine.protocol.WorkerMetricsProtocol;
import org.apache.seatunnel.engine.rpc.CheckpointTaskGateway;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.rpc.WorkerExecutionGateway;
import org.apache.seatunnel.engine.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.readEndpoint;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.writeBarrier;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.writeBlobs;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.writeEndpoint;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.writeGroup;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.writeStates;
import static org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.writeTask;

/** Routes worker and checkpoint operations through the transport selected for this member. */
public final class MemberCommandGateway implements WorkerTaskGateway, WorkerExecutionGateway {
    private final EngineMember member;
    private final MemberRpcTransport transport;
    private final MemberEndpoint pinnedCoordinator;
    private final Function<MemberEndpoint, MemberEndpoint> rpcEndpoints;

    /** Resolves logical member addresses to currently advertised RPC endpoints at send time. */
    public MemberCommandGateway(
            EngineMember member,
            MemberRpcTransport transport,
            Function<MemberEndpoint, MemberEndpoint> rpcEndpoints) {
        this(member, transport, rpcEndpoints, null);
    }

    private MemberCommandGateway(
            EngineMember member,
            MemberRpcTransport transport,
            Function<MemberEndpoint, MemberEndpoint> rpcEndpoints,
            MemberEndpoint pinnedCoordinator) {
        this.pinnedCoordinator = pinnedCoordinator;
        this.member = member;
        this.transport = transport;
        this.rpcEndpoints = rpcEndpoints;
    }

    /** Returns the worker's source, sink and checkpoint reporting gateway. */
    public WorkerTaskGateway workerTasks() {
        return this;
    }

    /** Returns the task execution service's state and metrics gateway. */
    public WorkerExecutionGateway workerExecution() {
        return this;
    }

    /** Recognizes the namespace before its version and operation are validated. */
    public static boolean handles(byte[] frame) {
        return MemberRpcFrame.matches(frame, WorkerCommandProtocol.MAGIC);
    }

    /** Dispatches one authenticated member frame and returns the engine's acknowledgement. */
    public CompletionStage<byte[]> handle(byte[] frame) throws Exception {
        return CompletableFuture.completedFuture(new WorkerCommandService(member).execute(frame));
    }

    private <T> CompletableFuture<T> call(
            Supplier<MemberEndpoint> destination,
            Command command,
            MemberRpcFrame.Writer body,
            MemberRpcFrame.ReplyDecoder<T> reply) {
        try {
            MemberEndpoint target = destination.get();
            MemberEndpoint endpoint =
                    Objects.requireNonNull(
                            rpcEndpoints.apply(target), "Member has no RPC endpoint: " + target);
            byte[] request = MemberRpcFrame.encode(WorkerCommandProtocol.MAGIC, command.id, body);
            return transport
                    .request(endpoint, request)
                    .thenApply(
                            bytes -> {
                                try {
                                    return MemberRpcFrame.readReply(
                                            bytes, WorkerCommandProtocol.MAGIC, command.id, reply);
                                } catch (IOException failure) {
                                    throw new CompletionException(failure);
                                }
                            });
        } catch (Exception failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private CompletableFuture<Object> send(
            MemberEndpoint target, Command command, MemberRpcFrame.Writer body) {
        return call(() -> target, command, body, in -> null);
    }

    private CompletableFuture<Object> sendToCoordinator(
            Command command, MemberRpcFrame.Writer body) {
        return call(this::coordinator, command, body, in -> null);
    }

    /** Pins a coordinator call to the logical endpoint whose wire capabilities were checked. */
    public MemberCommandGateway forCoordinator(MemberEndpoint coordinator) {
        return new MemberCommandGateway(
                member, transport, rpcEndpoints, Objects.requireNonNull(coordinator));
    }

    private MemberEndpoint coordinator() {
        if (pinnedCoordinator != null) {
            return pinnedCoordinator;
        }
        MemberEndpoint elected = member.getClusterBackend().coordinatorEndpoint();
        if (elected == null) {
            throw member.getClusterBackend()
                    .coordinatorUnavailable("No coordinator elected for worker RPC");
        }
        return elected;
    }

    /** Looks up a task's terminal state on the current coordinator. */
    public boolean coordinatorTaskIsEnded(TaskGroupLocation group) {
        return call(
                        this::coordinator,
                        Command.TASK_ENDED,
                        out -> writeGroup(out, group),
                        DataInputStream::readBoolean)
                .join();
    }

    /** Returns an error-counter handle that follows the elected owner across task callbacks. */
    public CounterStateStore<String> workerErrorCounters() {
        return new CoordinatorErrorCounters(this);
    }

    <T> T counterCall(
            Command command,
            String key,
            MemberRpcFrame.Writer arguments,
            MemberRpcFrame.ReplyDecoder<T> result) {
        return call(
                        this::coordinator,
                        command,
                        out -> {
                            MemberRpcFrame.writeBytes(out, key.getBytes(StandardCharsets.UTF_8));
                            arguments.write(out);
                        },
                        result)
                .join();
    }

    @Override
    public String instanceName() {
        return member.getClusterBackend().localEndpoint().toString();
    }

    @Override
    public boolean isActive() {
        return member.isRunning();
    }

    @Override
    public SeaTunnelMetricsContext readCoordinatorTaskMetrics(TaskLocation task) {
        return call(
                        this::coordinator,
                        Command.READ_METRICS,
                        out -> writeTask(out, task),
                        WorkerMetricsProtocol::read)
                .join();
    }

    @Override
    public MemberEndpoint assignedWorker(TaskLocation task)
            throws InterruptedException, ExecutionException {
        return call(
                        this::coordinator,
                        Command.ADDRESS,
                        out -> writeGroup(out, task.getTaskGroupLocation()),
                        in -> in.readBoolean() ? readEndpoint(in) : null)
                .get();
    }

    @Override
    public CompletableFuture<?> reportState(TaskGroupLocation group, TaskExecutionState state) {
        return sendToCoordinator(
                Command.EXECUTION_STATE,
                out -> {
                    writeGroup(out, state.getTaskGroupLocation());
                    out.writeUTF(state.getExecutionState().name());
                    out.writeBoolean(state.getThrowableMsg() != null);
                    if (state.getThrowableMsg() != null) {
                        MemberRpcFrame.writeBytes(
                                out, state.getThrowableMsg().getBytes(StandardCharsets.UTF_8));
                    }
                });
    }

    @Override
    public CompletableFuture<?> reportMetrics(Map<TaskLocation, SeaTunnelMetricsContext> metrics) {
        return sendToCoordinator(
                Command.REPORT_METRICS,
                out -> {
                    out.writeInt(metrics.size());
                    for (Map.Entry<TaskLocation, SeaTunnelMetricsContext> entry :
                            metrics.entrySet()) {
                        writeTask(out, entry.getKey());
                        WorkerMetricsProtocol.write(out, entry.getValue());
                    }
                });
    }

    @Override
    public CompletionStage<Object> reportStatus(TaskLocation task, SeaTunnelTaskState status) {
        return sendToCoordinator(
                Command.TASK_STATUS,
                out -> {
                    writeTask(out, task);
                    out.writeUTF(status.name());
                });
    }

    @Override
    public CompletionStage<Object> acknowledgeCheckpoint(
            TaskLocation task, CheckpointBarrier barrier, List<ActionSubtaskState> states) {
        return sendToCoordinator(
                Command.ACK_CHECKPOINT,
                out -> {
                    writeTask(out, task);
                    writeBarrier(out, barrier);
                    writeStates(out, states);
                });
    }

    @Override
    public CompletionStage<Object> schemaChangeBeforeCheckpoint(TaskLocation task) {
        return sendToCoordinator(
                Command.SCHEMA_BEFORE,
                out -> {
                    writeTask(out, task);
                });
    }

    @Override
    public CompletionStage<Object> schemaChangeAfterCheckpoint(TaskLocation task) {
        return sendToCoordinator(
                Command.SCHEMA_AFTER,
                out -> {
                    writeTask(out, task);
                });
    }

    @Override
    public CompletionStage<Object> closeIdleReader(long jobId, TaskLocation task) {
        return sendToCoordinator(
                Command.CLOSE_IDLE,
                out -> {
                    writeTask(out, task);
                    out.writeLong(jobId);
                });
    }

    @Override
    public CompletionStage<Object> notifyLastCheckpoint(long jobId, TaskLocation task) {
        return sendToCoordinator(
                Command.LAST_CHECKPOINT,
                out -> {
                    writeTask(out, task);
                    out.writeLong(jobId);
                });
    }

    @Override
    public CompletionStage<Object> deliverBarrier(
            Barrier barrier, TaskLocation target, MemberEndpoint owner) {
        return send(
                owner,
                Command.DELIVER_BARRIER,
                out -> {
                    writeTask(out, target);
                    writeBarrier(out, (CheckpointBarrier) barrier);
                });
    }

    @Override
    public CompletionStage<Object> assignSplits(
            TaskLocation reader, List<byte[]> splits, MemberEndpoint owner) {
        return send(
                owner,
                Command.ASSIGN_SPLITS,
                out -> {
                    writeTask(out, reader);
                    writeBlobs(out, splits);
                });
    }

    @Override
    public CompletionStage<Object> sendEnumeratorEvent(
            TaskLocation reader, TaskLocation enumerator, SourceEvent event, MemberEndpoint owner) {
        return send(
                owner,
                Command.ENUMERATOR_EVENT,
                out -> {
                    writeTask(out, reader);
                    writeTask(out, enumerator);
                    writeEvent(out, event);
                });
    }

    @Override
    public CompletionStage<Object> readerFinished(
            TaskLocation reader, TaskLocation enumerator, MemberEndpoint owner) {
        return send(
                owner,
                Command.READER_FINISHED,
                out -> {
                    writeTask(out, enumerator);
                    writeTask(out, reader);
                });
    }

    @Override
    public CompletionStage<Object> registerReader(
            TaskLocation reader, TaskLocation enumerator, MemberEndpoint owner) {
        return send(
                owner,
                Command.REGISTER_READER,
                out -> {
                    writeTask(out, enumerator);
                    writeTask(out, reader);
                    writeEndpoint(out, member.getClusterBackend().localEndpoint());
                });
    }

    @Override
    public CompletionStage<Object> requestSplit(
            TaskLocation reader, TaskLocation enumerator, MemberEndpoint owner) {
        return send(
                owner,
                Command.REQUEST_SPLIT,
                out -> {
                    writeTask(out, enumerator);
                    writeTask(out, reader);
                });
    }

    @Override
    public CompletionStage<Object> sendReaderEvent(
            TaskLocation enumerator, TaskLocation reader, SourceEvent event, MemberEndpoint owner) {
        return send(
                owner,
                Command.READER_EVENT,
                out -> {
                    writeTask(out, enumerator);
                    writeTask(out, reader);
                    writeEvent(out, event);
                });
    }

    @Override
    public CompletionStage<Object> restoreSplits(
            TaskLocation enumerator, List<byte[]> splits, int index, MemberEndpoint owner) {
        return send(
                owner,
                Command.RESTORE_SPLITS,
                out -> {
                    writeTask(out, enumerator);
                    writeBlobs(out, splits);
                    out.writeInt(index);
                });
    }

    @Override
    public CompletionStage<Object> registerWriter(
            TaskLocation writer, TaskLocation committer, MemberEndpoint owner) {
        return send(
                owner,
                Command.REGISTER_WRITER,
                out -> {
                    writeTask(out, committer);
                    writeTask(out, writer);
                    writeEndpoint(out, member.getClusterBackend().localEndpoint());
                });
    }

    @Override
    public CompletionStage<Object> prepareCommit(
            Barrier barrier, TaskLocation committer, byte[] commitInfo, MemberEndpoint owner) {
        return send(
                owner,
                Command.PREPARE_COMMIT,
                out -> {
                    writeTask(out, committer);
                    writeBarrier(out, (CheckpointBarrier) barrier);
                    out.writeBoolean(commitInfo != null);
                    if (commitInfo != null) {
                        MemberRpcFrame.writeBytes(out, commitInfo);
                    }
                });
    }

    private static void writeEvent(DataOutputStream out, SourceEvent event) throws IOException {
        out.writeUTF(event.getClass().getName());
        MemberRpcFrame.writeBytes(out, SerializationUtils.serialize(event));
    }

    @Override
    public CompletableFuture<Object> reportCheckpointError(TaskLocation task, Throwable failure) {
        return sendToCoordinator(
                Command.CHECKPOINT_ERROR,
                out -> {
                    writeTask(out, task);
                    MemberRpcFrame.writeBytes(
                            out,
                            ExceptionUtils.getMessage(failure).getBytes(StandardCharsets.UTF_8));
                });
    }

    /**
     * Resolves the current task owner for each checkpoint mutation before choosing its RPC
     * endpoint.
     */
    public CheckpointTaskGateway checkpointTasks(
            Function<TaskGroupLocation, MemberEndpoint> owners) {
        return new CheckpointTaskGateway() {
            @Override
            public CompletionStage<?> start(TaskLocation task) {
                return send(
                        owners.apply(task.getTaskGroupLocation()),
                        Command.START,
                        out -> {
                            writeTask(out, task);
                        });
            }

            @Override
            public CompletionStage<?> restore(TaskLocation task, List<ActionSubtaskState> states) {
                return send(
                        owners.apply(task.getTaskGroupLocation()),
                        Command.RESTORE,
                        out -> {
                            writeTask(out, task);
                            writeStates(out, states);
                        });
            }

            @Override
            public CompletionStage<?> trigger(TaskLocation task, CheckpointBarrier barrier) {
                return send(
                        owners.apply(task.getTaskGroupLocation()),
                        Command.TRIGGER,
                        out -> {
                            writeTask(out, task);
                            writeBarrier(out, barrier);
                        });
            }

            @Override
            public CompletionStage<?> completed(TaskLocation task, long id) {
                return send(
                        owners.apply(task.getTaskGroupLocation()),
                        Command.COMPLETE,
                        out -> {
                            writeTask(out, task);
                            out.writeLong(id);
                        });
            }

            @Override
            public CompletionStage<?> ended(TaskLocation task, long id) {
                return send(
                        owners.apply(task.getTaskGroupLocation()),
                        Command.END,
                        out -> {
                            writeTask(out, task);
                            out.writeLong(id);
                        });
            }
        };
    }
}
