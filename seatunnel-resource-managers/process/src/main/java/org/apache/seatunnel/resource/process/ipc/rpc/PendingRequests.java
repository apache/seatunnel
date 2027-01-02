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

package org.apache.seatunnel.resource.process.ipc.rpc;

import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.resource.process.ipc.channel.IpcDuplexHandler;
import org.apache.seatunnel.resource.process.ipc.protocol.InboundFrame;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcEnvelope;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcPromise;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcReply;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcRequest;
import org.apache.seatunnel.resource.process.ipc.protocol.TrafficClass;

import com.hazelcast.nio.ObjectDataInput;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Correlates replies with locally issued requests and reserves capacity for priority traffic.
 *
 * <p>The registry retains only futures. Serialized frames can be discarded after a write, while
 * their byte charges remain tied to completion. The registry lock guards both admission and
 * removal. Completion callbacks run outside it.
 */
public final class PendingRequests implements IpcDuplexHandler<InboundFrame, IpcEnvelope> {
    @Override
    public Class<InboundFrame> inboundType() {
        return InboundFrame.class;
    }

    @Override
    public Class<IpcEnvelope> outboundType() {
        return IpcEnvelope.class;
    }

    private final IpcSettings settings;
    private final int maxOrdinary;
    private final int normalAndCheckpoint;

    public PendingRequests(IpcSettings settings) {
        this.settings = settings;
        this.normalAndCheckpoint = settings.maxPending() - settings.reservedControl();
        this.maxOrdinary = normalAndCheckpoint - settings.reservedCheckpoint();
    }

    private final Map<Long, IpcPromise<?>> pending = new HashMap<>();
    private int ordinaryPending;
    private int checkpointPending;

    /** A sustained backlog can pause new allocations without blocking renewal or cancellation. */
    public boolean underPressure() {
        synchronized (pending) {
            return ordinaryPending >= maxOrdinary * settings.pendingRatio()
                    || pending.size() >= settings.maxPending() * settings.pendingRatio();
        }
    }

    public int size() {
        synchronized (pending) {
            return pending.size();
        }
    }

    private boolean closed;

    /**
     * Admits a local request before encoding and arms its deadline. Replies pass through without
     * taking a slot.
     *
     * <p>A timeout invalidates the channel because the remote operation may have started. A late
     * deployment must never outlive its reservation.
     */
    @Override
    public void write(IpcChannelHandlerContext ctx, IpcEnvelope message) throws Exception {
        if (message instanceof IpcRequest<?, ?>) {
            IpcRequest<?, ?> request = (IpcRequest<?, ?>) message;
            if (!register(request.id, request.trafficClass(), request.completion())) {
                throw new IOException("Job channel closed or overloaded: " + request.type);
            }
            // A timed-out deployment cannot be allowed to outlive its reservation.
            request.completion()
                    .orTimeout(settings.requestTimeoutMs(), TimeUnit.MILLISECONDS)
                    .whenComplete(
                            (value, failure) -> {
                                if (failure instanceof TimeoutException) {
                                    ctx.close(failure);
                                }
                            });
        }
        ctx.write(message);
    }

    /**
     * Completes matching replies directly on the reader. Requests continue to the independent
     * dispatcher, allowing a handler to wait for a nested call to the peer.
     */
    @Override
    public IpcReply<?> channelRead(IpcChannelHandlerContext ctx, InboundFrame frame)
            throws Exception {
        if (!frame.type.isReply()) {
            return ctx.fireChannelRead(frame);
        }
        try (frame) {
            complete(frame.id, frame.type, frame.data);
        }
        return null;
    }

    @Override
    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
        failAll(cause);
        ctx.fireChannelInactive(cause);
    }

    /**
     * Reserves one in-flight slot. A completion hook returns the slot even on serialization
     * failure.
     */
    private boolean register(long id, TrafficClass trafficClass, IpcPromise<?> future) {
        synchronized (pending) {
            if (closed || !canAdmitLocked(trafficClass)) {
                return false;
            }
            pending.put(id, future);
            if (trafficClass == TrafficClass.ORDINARY) {
                ordinaryPending++;
            } else if (trafficClass == TrafficClass.CHECKPOINT) {
                checkpointPending++;
            }
        }
        future.whenComplete((result, error) -> releasePending(id, trafficClass));
        return true;
    }

    /**
     * Decodes a reply only while its request remains outstanding. The future is completed outside
     * the registry monitor.
     */
    private void complete(long id, IpcMessage type, ObjectDataInput input) throws IOException {
        IpcPromise<?> request;
        synchronized (pending) {
            request = pending.get(id);
        }
        if (request == null) {
            return;
        }
        if (type == IpcMessage.BUSY) {
            request.completeExceptionally(new IpcBusyException(input.<String>readObject()));
        } else if (type == IpcMessage.FAILURE) {
            request.completeExceptionally(new IOException(input.<String>readObject()));
        } else {
            request.completeFrom(input);
        }
    }

    /** Closes admission and detaches all pending calls before notifying their waiters. */
    private void failAll(Throwable error) {
        List<IpcPromise<?>> outstanding;
        synchronized (pending) {
            closed = true;
            outstanding = new ArrayList<>(pending.values());
            pending.clear();
            ordinaryPending = 0;
            checkpointPending = 0;
        }
        outstanding.forEach(request -> request.completeExceptionally(error));
    }

    /**
     * Checks the shared limit and reserved windows while holding the pending-request monitor. The
     * final slot in the control window is reserved for a renewal.
     */
    private boolean canAdmitLocked(TrafficClass trafficClass) {
        int total = pending.size();
        if (trafficClass == TrafficClass.LEASE) {
            return total < settings.maxPending();
        }
        if (total >= settings.maxPending() - 1) {
            return false;
        }
        switch (trafficClass) {
            case CONTROL:
                return true;
            case CHECKPOINT:
                // Checkpoints can also use idle ordinary capacity.
                return checkpointPending < settings.reservedCheckpoint()
                        || total < normalAndCheckpoint;
            default:
                return ordinaryPending < maxOrdinary && total < normalAndCheckpoint;
        }
    }

    /** Returns the reservation exactly once, including when disconnect races with a reply. */
    private void releasePending(long id, TrafficClass trafficClass) {
        synchronized (pending) {
            IpcPromise<?> removed = pending.remove(id);
            if (removed == null) {
                return;
            }
            if (trafficClass == TrafficClass.ORDINARY) {
                ordinaryPending--;
            } else if (trafficClass == TrafficClass.CHECKPOINT) {
                checkpointPending--;
            }
        }
    }
}
