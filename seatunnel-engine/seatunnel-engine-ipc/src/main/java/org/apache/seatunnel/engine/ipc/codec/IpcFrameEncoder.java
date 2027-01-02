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

package org.apache.seatunnel.engine.ipc.codec;

import org.apache.seatunnel.engine.ipc.IpcSettings;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.engine.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.engine.ipc.flow.DefaultIpcBudgetPolicy;
import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetPolicy;
import org.apache.seatunnel.engine.ipc.flow.TrafficClass;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import java.io.IOException;
import java.util.Objects;

/**
 * Encodes on the submitting thread. The wire class sets the payload limit and the local policy
 * selects the pool. A rejected message never writes a partial header to the stream.
 */
public final class IpcFrameEncoder implements IpcOutboundHandler<OutboundFrame<?>> {
    private final IpcSettings settings;
    private final Class<?> keyType;
    private final IpcBudgetPolicy budgetPolicy;

    /** @param settings per-connection limits shared with the decoder */
    public IpcFrameEncoder(IpcSettings settings) {
        this(settings, Object.class, new DefaultIpcBudgetPolicy(settings));
    }

    /**
     * @param settings local message limits and wire classification
     * @param keyType expected local key class, checked before reserving space or invoking user code
     * @param budgetPolicy selects the outbound pool for each concurrent write
     */
    public IpcFrameEncoder(IpcSettings settings, Class<?> keyType, IpcBudgetPolicy budgetPolicy) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.keyType = Objects.requireNonNull(keyType, "keyType");
        this.budgetPolicy = Objects.requireNonNull(budgetPolicy, "budgetPolicy");
    }

    @Override
    public OutboundFrame<?> matchOutbound(Object message) {
        return IpcOutboundHandler.match(OutboundFrame.class, message);
    }

    /**
     * Charge transferred storage up front or let the encoder reserve pages as it writes. The
     * submitting thread owns the reservation until the transport accepts the frame.
     *
     * @param ctx next step towards the transport
     * @param message frame to encode on the submitting thread
     * @throws Exception if validation, admission, serialization or enqueueing fails
     */
    @Override
    public void write(IpcChannelHandlerContext ctx, OutboundFrame<?> message) throws Exception {
        keyType.cast(message.orderingKey);
        TrafficClass trafficClass = settings.trafficClass(message.type);
        int limit = payloadLimit(trafficClass);
        IpcBudget.Reservation pending = null;
        try {
            EncodedFrame<?> frame;
            if (message.payload instanceof IpcPayload) {
                IpcPayload payload = (IpcPayload) message.payload;
                // The peer sees the logical length, but the writer retains the complete arrays.
                if (payload.length() > limit) {
                    throw new IOException("IPC payload too large");
                }
                pending = outboundBudget(message.type).acquire(payload.retainedBytes());
                frame = EncodedFrame.transfer(message, trafficClass, payload, pending);
            } else {
                pending = outboundBudget(message.type).acquire();
                frame =
                        EncodedFrame.encode(
                                message,
                                trafficClass,
                                limit,
                                settings.framingProfile().segmentBytes,
                                pending);
            }
            ctx.write(frame);
            pending = null; // The writer now releases the reservation on flush or discard.
        } finally {
            if (pending != null) {
                pending.close();
            }
        }
    }

    /** Priority frames must fit between two segments of an ordinary frame. */
    private int payloadLimit(TrafficClass trafficClass) {
        if (trafficClass == TrafficClass.PRIORITY) {
            return settings.framingProfile().segmentBytes;
        }
        return settings.maxMessageBytes;
    }

    /** Resolve the pool only after validating the key and any known payload length. */
    private IpcBudget outboundBudget(int type) {
        return Objects.requireNonNull(budgetPolicy.outboundBudget(type), "outboundBudget");
    }
}
