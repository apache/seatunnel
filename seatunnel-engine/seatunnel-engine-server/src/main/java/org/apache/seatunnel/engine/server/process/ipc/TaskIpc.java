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

package org.apache.seatunnel.engine.server.process.ipc;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.exception.JobProcessBusyException;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskRuntimeGateway.TerminalMetricsTooLarge;
import org.apache.seatunnel.engine.server.process.ipc.PendingRequests.TrafficClass;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.BarrierFlowOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkRegisterOperation;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RequestSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceNoMoreElementOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.CHECKPOINT_MASTER;
import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.isCheckpoint;
import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.isControl;
import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.isLease;

/** Per-endpoint routing and backpressure for task commands. Shared by all local task groups. */
public final class TaskIpc {
    /**
     * Reserve 16 KiB of the control frame for the execution identity, envelope and marker. Java
     * serialization encodes strings in modified UTF-8, including two bytes for NUL and three per
     * surrogate. Keep the exception type and the start of the message intact.
     */
    public static TaskExecutionState statusForWire(TaskExecutionState state) {
        String detail = state.getThrowableMsg();
        if (detail == null || detail.length() <= 16 * 1024) {
            return state;
        }
        int remaining = 48 * 1024;
        for (int i = 0; i < detail.length(); i++) {
            char ch = detail.charAt(i);
            remaining -= ch > 0 && ch <= 0x7f ? 1 : ch <= 0x7ff ? 2 : 3;
            if (remaining < 0) {
                int end =
                        Character.isLowSurrogate(ch)
                                        && Character.isHighSurrogate(detail.charAt(i - 1))
                                ? i - 1
                                : i;
                return new TaskExecutionState(
                        state.getTaskGroupLocation(),
                        state.getExecutionState(),
                        detail.substring(0, end) + " [truncated]",
                        state.getExecutionId());
            }
        }
        return state;
    }

    private final JobProcessChannel channel;
    // Each end of the pipe bounds its own fan-out. Even when all three windows are full,
    // four of the 32 handlers remain available for nested assignments and reader callbacks.
    private final Semaphore splitRequests = new Semaphore(8, true);
    private final Semaphore barriers = new Semaphore(16, true);
    // Bound concurrent reader closes, but leave the nested CloseIdleReaderOperation free
    // to reach the master while the outer SourceNoMoreElementOperation holds a permit.
    // Readiness must not wait for a split permit held until the enumerator opens.
    private final Semaphore lifecycle = new Semaphore(4, true);
    // Bound concurrent checkpoint acknowledgements so parallel readers with multi-MiB
    // state snapshots cannot buffer dozens of serialized frames simultaneously in the writer queue.
    private final Semaphore checkpointAcks = new Semaphore(4, true);

    public TaskIpc(JobProcessChannel channel) {
        this.channel = channel;
    }

    // One owner per endpoint. The parent sends cancellations, the child reports failure.
    // A deployment can post each only once. Queue these small intents at the owner rather
    // than spending physical request slots while a previous control message is in flight.
    private java.util.concurrent.CompletableFuture<Void> previous =
            java.util.concurrent.CompletableFuture.completedFuture(null);

    public synchronized <E> CompletableFuture<E> sendControl(String command, Object... args) {
        var delivery =
                previous.thenCompose(
                        ignored -> {
                            if (!"status".equals(command)) {
                                return channel.<E>request(command, args);
                            }
                            CompletableFuture<E> result = new CompletableFuture<>();
                            sendStatus(command, args, result);
                            return result;
                        });
        previous = delivery.handle((ignored, failure) -> null);
        return new CompletableFuture<>(delivery);
    }

    /**
     * A BUSY is proof that the peer has not executed this status. Never retry an unknown outcome.
     */
    private <E> void sendStatus(String command, Object[] args, CompletableFuture<E> result) {
        channel.<E>request(command, args)
                .whenComplete(
                        (value, failure) -> {
                            if (failure instanceof JobProcessBusyException) {
                                // Keep just the head of the ordered queue in flight. Do not park a
                                // reply thread.
                                CompletableFuture.delayedExecutor(25, TimeUnit.MILLISECONDS)
                                        .execute(() -> sendStatus(command, args, result));
                            } else if (failure != null) {
                                result.completeExceptionally(failure);
                            } else {
                                result.complete(value);
                            }
                        });
    }

    /** Only a proven rejection may be retried. Never downgrade a timeout to a bare status. */
    public void handOffTerminal(Object... payload) {
        for (; ; ) {
            try {
                channel.request(JobProcessChannel.TERMINAL, payload).join();
                return;
            } catch (CompletionException failure) {
                Throwable cause = failure.getCause();
                if (cause instanceof IOException
                        && cause.getCause() instanceof IpcFrame.LimitExceeded) {
                    throw new TerminalMetricsTooLarge(channel.maxFrameBytes());
                }
                if (!(cause instanceof JobProcessBusyException)) {
                    throw failure;
                }
                try {
                    Thread.sleep(25);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new CompletionException(interrupted);
                }
            }
        }
    }

    public <E> CompletableFuture<E> sendToMaster(Operation op) {
        if (op instanceof TaskAcknowledgeOperation
                || op instanceof CheckpointErrorReportOperation) {
            return request(CHECKPOINT_MASTER, op);
        }
        if (!(op instanceof LastCheckpointNotifyOperation)) {
            return request("master", op);
        }
        // A child must confirm delivery before entering PREPARE_CLOSE. Only a BUSY reply
        // guarantees the handler never started. Timeouts and application errors cannot be retried.
        for (int attempt = 0; ; attempt++) {
            CompletableFuture<E> reply = request("master", op);
            try {
                reply.join();
                return reply;
            } catch (CompletionException failure) {
                if (!(failure.getCause() instanceof JobProcessBusyException) || attempt >= 3) {
                    throw failure;
                }
                try {
                    Thread.sleep(50L * (attempt + 1));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new CompletionException(interrupted);
                }
            }
        }
    }

    public <E> CompletableFuture<E> sendToMember(Operation op, Address address) {
        return request("member", op, address);
    }

    // The worker also forwards operations from remote members, including thread-mode senders.
    public <E> CompletableFuture<E> invoke(Operation op, Address caller) {
        return request("invoke", op, caller);
    }

    public <E> CompletableFuture<E> request(String command, Object... args) {
        Object op = args.length == 0 ? null : args[0];
        boolean notification = "event".equals(command) || "report".equals(command);
        Semaphore window;
        if (op instanceof RequestSplitOperation || op instanceof RestoredSplitOperation) {
            window = splitRequests;
        } else if (op instanceof TaskAcknowledgeOperation) {
            window = checkpointAcks;
        } else if (op != null && op.getClass() == BarrierFlowOperation.class) {
            // SinkPrepareCommitOperation extends BarrierFlowOperation but is a nested callback.
            window = barriers;
        } else if (op instanceof SourceRegisterOperation
                || op instanceof SourceNoMoreElementOperation
                || op instanceof SinkRegisterOperation
                || op instanceof GetTaskGroupAddressOperation
                || op instanceof TaskReportStatusOperation
                || notification) {
            window = lifecycle;
        } else {
            return channel.request(command, args);
        }
        try {
            if (notification) {
                // Cancellation interrupts task threads before close. Match the caller's join()
                // and preserve the interrupt flag while delivering close events and metrics.
                window.acquireUninterruptibly();
            } else {
                window.acquire();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CompletionException(e);
        }
        try {
            CompletableFuture<E> reply = channel.request(command, args);
            reply.whenComplete((result, error) -> window.release());
            return reply;
        } catch (RuntimeException | Error failure) {
            window.release();
            throw failure;
        }
    }

    /** Resolve routing before enqueueing. The pipe writer only compares opaque keys. */
    static Object orderingKey(TrafficClass traffic, Object[] args) {
        if (traffic == TrafficClass.LEASE
                || traffic == TrafficClass.CONTROL
                || traffic == TrafficClass.STATUS) {
            return null;
        }
        for (Object argument : args) {
            if (argument instanceof TaskGroupLocation) {
                return argument;
            }
            if (argument instanceof TaskExecutionState) {
                return ((TaskExecutionState) argument).getTaskGroupLocation();
            }
            if (argument instanceof TaskGroupImmutableInformation) {
                return ((TaskGroupImmutableInformation) argument).getTaskGroupLocation();
            }
            if (argument instanceof TaskLocation) {
                return ((TaskLocation) argument).getTaskGroupLocation();
            }
            if (argument instanceof TaskAcknowledgeOperation) {
                var target = ((TaskAcknowledgeOperation) argument).getTaskLocation();
                return target == null ? null : target.getTaskGroupLocation();
            }
            if (argument instanceof TracingOperation) {
                return ((TracingOperation) argument).orderingKey();
            }
        }
        return null;
    }

    // A restored split can be as large as its checkpoint. Charge both hops to the
    // same bounded state budget without moving nested member calls to the callback pool.
    static TrafficClass trafficClassFor(String command, Object[] args) {
        if (isLease(command)) {
            return TrafficClass.LEASE;
        }
        if (JobProcessChannel.TERMINAL.equals(command)) {
            return TrafficClass.TERMINAL;
        }
        if ("status".equals(command)) {
            return TrafficClass.STATUS;
        }
        if (isControl(command)) {
            return TrafficClass.CONTROL;
        }
        if (isCheckpoint(command)
                || (("member".equals(command) || "invoke".equals(command))
                        && args.length > 0
                        && (args[0] instanceof RestoredSplitOperation
                                || args[0] instanceof AssignSplitOperation))) {
            return TrafficClass.CHECKPOINT;
        }
        return TrafficClass.ORDINARY;
    }
}
