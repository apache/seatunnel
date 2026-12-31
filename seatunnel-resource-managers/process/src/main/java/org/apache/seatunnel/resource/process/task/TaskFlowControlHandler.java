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
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.resource.process.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcEnvelope;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcRequest;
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

    private final Semaphore checkpointCallbacks;
    private final Semaphore splitRequests;
    private final Semaphore barriers;
    private final Semaphore lifecycle;

    public TaskFlowControlHandler(long heapBytes) {
        this(heapBytes, IpcSettings.defaults());
    }

    /**
     * The child JVM may report a slightly smaller heap than requested. Respect its actual heap and
     * the worker's precomputed limit. A snapshot can also hold a frame and a nested reply.
     */
    public TaskFlowControlHandler(long heapBytes, IpcSettings settings) {
        long heapSlots = Math.max(1, heapBytes / (3L * settings.maxMessageBytes()));
        this.barriers =
                new Semaphore((int) Math.min(settings.barrierConcurrency(), heapSlots), true);
        this.checkpointCallbacks = new Semaphore(settings.callbackConcurrency());
        this.splitRequests = new Semaphore(settings.splitConcurrency(), true);
        // Readiness cannot wait for a split permit held until the enumerator opens.
        this.lifecycle = new Semaphore(settings.lifecycleConcurrency(), true);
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
