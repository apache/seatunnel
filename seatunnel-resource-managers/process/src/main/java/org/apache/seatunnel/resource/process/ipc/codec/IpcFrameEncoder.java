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

package org.apache.seatunnel.resource.process.ipc.codec;

import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.resource.process.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcEnvelope;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcReply;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcRequest;
import org.apache.seatunnel.resource.process.ipc.protocol.TrafficClass;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.ObjectDataOutputStream;

import java.io.IOException;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntPredicate;

/** Serialize request and reply payloads with independent per-channel byte budgets. */
public final class IpcFrameEncoder implements IpcOutboundHandler<IpcEnvelope> {
    @Override
    public Class<IpcEnvelope> outboundType() {
        return IpcEnvelope.class;
    }

    private final IpcSettings settings;
    private final InternalSerializationService serializer;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Map<TrafficClass, Semaphore> budgets = new EnumMap<>(TrafficClass.class);
    // A checkpoint may wait for capacity. Never let two partial encodes wait for each other.
    private final Semaphore checkpointEncoder = new Semaphore(1, true);

    public IpcFrameEncoder(InternalSerializationService serializer, IpcSettings settings) {
        this.settings = settings;
        this.serializer = serializer;
        for (TrafficClass traffic : TrafficClass.values()) {
            budgets.put(traffic, new Semaphore(settings.windowBytes(traffic)));
        }
    }

    /** Outstanding requests retain their charge until the reply arrives. */
    public int usedBytes() {
        int used = settings.inboundLimit();
        for (Semaphore window : budgets.values()) {
            used -= window.availablePermits();
        }
        return used;
    }

    public boolean underPressure() {
        for (Map.Entry<TrafficClass, Semaphore> entry : budgets.entrySet()) {
            int limit = settings.windowBytes(entry.getKey());
            if (limit - entry.getValue().availablePermits() >= settings.byteRatio() * limit) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
        closed.set(true);
        ctx.fireChannelInactive(cause);
    }

    /**
     * Serializes a local request or a peer reply before it reaches the writer queue.
     *
     * <p>Requests retain their byte reservation until completion. A reply has no acknowledgement
     * and releases its bytes after the writer flushes it.
     *
     * @param ctx position before the writer in outbound order
     * @param message an admitted request or a reply produced by the dispatcher
     * @throws Exception if encoding, byte admission or queueing fails
     */
    @Override
    public void write(IpcChannelHandlerContext ctx, IpcEnvelope message) throws Exception {
        if (message instanceof IpcRequest<?, ?>) {
            IpcRequest<?, ?> request = (IpcRequest<?, ?>) message;
            TrafficClass traffic = request.trafficClass();
            OutboundFrame frame;
            try {
                frame = encode(request.id, request.type, traffic, request);
            } catch (RejectedExecutionException saturated) {
                throw new IOException(
                        "Job channel outbound byte budget saturated: " + request.type, saturated);
            } catch (IllegalStateException oversized) {
                throw new IOException(
                        "Job IPC frame exceeds "
                                + settings.frameLimit(traffic)
                                + "-byte limit: "
                                + request.type,
                        oversized);
            }
            // The peer owns the bytes until its reply. Capture only the charge, not the frame.
            int size = frame.size();
            request.completion().whenComplete((value, error) -> budgets.get(traffic).release(size));
            if (!request.completion().isDone()) {
                ctx.write(frame);
            }
        } else {
            ctx.write(encodeReply((IpcReply<?>) message));
        }
    }

    /**
     * Keeps renewal replies independent of the control budget. An oversized response becomes a
     * bounded failure response instead of leaving the caller waiting.
     */
    private OutboundFrame encodeReply(IpcReply<?> reply) throws IOException {
        try {
            return encode(reply.id, reply.type, reply.trafficClass, reply);
        } catch (IllegalStateException oversized) {
            if (reply.type == IpcMessage.FAILURE) {
                throw oversized;
            }
            return encode(
                    reply.id,
                    IpcMessage.FAILURE,
                    reply.trafficClass,
                    new IpcReply<>(
                            reply.id, IpcMessage.FAILURE, "Job IPC reply exceeds byte limit"));
        }
    }

    /**
     * Reserves bytes as the buffer grows and returns every partial charge on failure. Checkpoint
     * serialization is bounded by a deadline to avoid two partial frames waiting on each other.
     */
    private OutboundFrame encode(
            long id, IpcMessage command, TrafficClass trafficClass, IpcEnvelope envelope)
            throws IOException {
        Semaphore budget = budgets.get(trafficClass);
        boolean checkpoint = trafficClass == TrafficClass.CHECKPOINT;
        long deadline =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.checkpointWaitMs());
        IntPredicate reserveBytes = budget::tryAcquire;
        if (checkpoint) {
            reserveBytes = bytes -> acquireCheckpointBytes(bytes, deadline);
        }
        OutboundFrame frame =
                new OutboundFrame(id, command, trafficClass, reserveBytes, budget, settings);
        if (checkpoint) {
            try {
                if (!checkpointEncoder.tryAcquire(
                        settings.checkpointWaitMs(), TimeUnit.MILLISECONDS)) {
                    throw new IOException("Timed out waiting for checkpoint encoder");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted waiting for checkpoint encoder", e);
            }
        }
        boolean complete = false;
        try {
            try (ObjectDataOutputStream data = new ObjectDataOutputStream(frame, serializer)) {
                envelope.writeTo(data);
            }
            complete = true;
            return frame;
        } finally {
            // The writer owns only complete frames. Return every partial charge on failure.
            if (!complete) {
                frame.discard();
            }
            if (checkpoint) {
                checkpointEncoder.release();
            }
        }
    }

    /** Waits for checkpoint capacity in short intervals so a disconnect can interrupt the wait. */
    private boolean acquireCheckpointBytes(int bytes, long deadline) {
        if (budgets.get(TrafficClass.CHECKPOINT).tryAcquire(bytes)) {
            return true;
        }
        while (!closed.get()) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) {
                return false;
            }
            try {
                if (budgets.get(TrafficClass.CHECKPOINT)
                        .tryAcquire(bytes, Math.min(100L, remainingMs), TimeUnit.MILLISECONDS)) {
                    return true;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RejectedExecutionException("Interrupted waiting for checkpoint bytes", e);
            }
        }
        return false;
    }
}
