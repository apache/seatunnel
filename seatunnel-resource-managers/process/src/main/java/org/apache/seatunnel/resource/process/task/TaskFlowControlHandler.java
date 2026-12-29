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

import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.BarrierFlowOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkRegisterOperation;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RequestSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceNoMoreElementOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.resource.process.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcEnvelope;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcRequest;
import org.apache.seatunnel.resource.process.ipc.rpc.PendingRequests;
import org.apache.seatunnel.resource.process.task.message.OperationCall;

import java.util.concurrent.CompletionException;
import java.util.concurrent.Semaphore;

/**
 * Applies per-connection backpressure to nested task operations before RPC admission.
 *
 * <p>Split requests, barriers and lifecycle calls have separate concurrency limits. A waiting
 * caller does not occupy a pending slot needed by a callback. Checkpoint fan-out uses a separate
 * window.
 */
public final class TaskFlowControlHandler implements IpcOutboundHandler<IpcEnvelope> {
    @Override
    public Class<IpcEnvelope> outboundType() {
        return IpcEnvelope.class;
    }

    private final Semaphore checkpointCallbacks =
            new Semaphore(PendingRequests.RESERVED_CHECKPOINT_PENDING);
    // Each end of the pipe bounds its own fan-out. Even when all three windows are full,
    // four of the 32 handlers remain available for nested assignments and reader callbacks.
    private final Semaphore splitRequests = new Semaphore(8, true);
    private static final int MAX_BARRIER_CALLS = 16;
    private static final long BYTES_PER_BARRIER = 3L * IpcFrameHeader.MAX_PAYLOAD;
    private final Semaphore barriers;
    // Bound concurrent reader closes, but leave the nested CloseIdleReaderOperation free
    // to reach the master while the outer SourceNoMoreElementOperation holds a permit.
    // Readiness must not wait for a split permit held until the enumerator opens.
    private final Semaphore lifecycle = new Semaphore(4, true);

    /**
     * Limit barrier fan-out before readers allocate checkpoint state. The serialized frame, the
     * reader's snapshot and the nested acknowledgement can coexist on the child heap. Both local
     * and remote enumerators must respect the destination's budget.
     *
     * @param heapBytes maximum heap of the job JVM served by this channel
     */
    public TaskFlowControlHandler(long heapBytes) {
        long concurrent = Math.max(1, Math.min(MAX_BARRIER_CALLS, heapBytes / BYTES_PER_BARRIER));
        this.barriers = new Semaphore((int) concurrent, true);
    }

    /**
     * Chooses a payload budget and acquires the operation's permit before forwarding a request.
     *
     * <p>The permit is returned when the underlying call finishes. A caller cancelling its view
     * cannot release capacity that the peer is still using. Close-time event and metric reports
     * preserve the interrupted status of a cancelling task.
     */
    @Override
    public void write(IpcChannelHandlerContext ctx, IpcEnvelope message) throws Exception {
        if (!(message instanceof IpcRequest<?, ?>)) {
            ctx.write(message);
            return;
        }
        IpcRequest<?, ?> request = (IpcRequest<?, ?>) message;
        IpcMessage command = request.type;
        TracingOperation operation = extractOperation(request);
        if ((command == IpcMessage.MEMBER || command == IpcMessage.INVOKE)
                && (operation instanceof RestoredSplitOperation
                        || operation instanceof AssignSplitOperation)) {
            request.useCheckpointBudget();
        }
        boolean notification = command == IpcMessage.EVENT || command == IpcMessage.REPORT;
        Semaphore window;
        if (command == IpcMessage.CHECKPOINT_CALLBACK) {
            window = checkpointCallbacks;
        } else if (operation instanceof RequestSplitOperation
                || operation instanceof RestoredSplitOperation) {
            window = splitRequests;
        } else if (operation != null && operation.getClass() == BarrierFlowOperation.class) {
            // SinkPrepareCommitOperation extends BarrierFlowOperation but is a nested callback.
            window = barriers;
        } else if (operation instanceof SourceRegisterOperation
                || operation instanceof SourceNoMoreElementOperation
                || operation instanceof SinkRegisterOperation
                || operation instanceof GetTaskGroupAddressOperation
                || operation instanceof TaskReportStatusOperation
                || notification) {
            window = lifecycle;
        } else {
            ctx.write(request);
            return;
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
        request.completion().whenComplete((result, failure) -> window.release());
        ctx.write(request);
    }

    /** Unwraps only the operation-bearing payloads that participate in task backpressure. */
    private TracingOperation extractOperation(IpcRequest<?, ?> request) {
        if (request.payload instanceof OperationCall) {
            return ((OperationCall) request.payload).getOperation();
        }
        if (request.payload instanceof TracingOperation) {
            return (TracingOperation) request.payload;
        }
        return null;
    }
}
