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
import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.flow.TrafficClass;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import java.io.IOException;
import java.util.Objects;

/**
 * Encodes on the submitting thread. A full normal queue cannot prevent a small priority frame from
 * being admitted, and a rejected message never writes a partial header to the stream.
 */
public final class IpcFrameEncoder implements IpcOutboundHandler<OutboundFrame<?>> {
    private final IpcSettings settings;
    private final Class<?> keyType;
    private final IpcBudget normal;
    private final IpcBudget priority;

    /** @param settings per-connection limits shared with the decoder */
    public IpcFrameEncoder(IpcSettings settings) {
        this(settings, Object.class);
    }

    /**
     * @param settings local message limits and wire classification
     * @param keyType expected local key class, checked before reserving space or invoking user code
     */
    public IpcFrameEncoder(IpcSettings settings, Class<?> keyType) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.keyType = Objects.requireNonNull(keyType, "keyType");
        normal = new IpcBudget(settings.maxPending, settings.maxQueuedBytes);
        priority = new IpcBudget(settings.maxPending, settings.segmentBytes);
    }

    @Override
    @SuppressWarnings("unchecked") // The pipeline matches the frame class independently of K.
    public Class<OutboundFrame<?>> outboundType() {
        return (Class<OutboundFrame<?>>) (Class<?>) OutboundFrame.class;
    }

    @Override
    public void write(IpcChannelHandlerContext ctx, OutboundFrame<?> message) throws Exception {
        keyType.cast(message.orderingKey);
        TrafficClass trafficClass = settings.trafficClass(message.type);
        boolean urgent = trafficClass == TrafficClass.PRIORITY;
        int limit = urgent ? settings.segmentBytes : settings.maxMessageBytes;
        IpcPayload transferred =
                message.payload instanceof IpcPayload ? (IpcPayload) message.payload : null;
        // The peer sees the logical length, but the writer retains the complete arrays.
        if (transferred != null && transferred.length() > limit) {
            throw new IOException("IPC payload too large");
        }
        IpcBudget budget = urgent ? priority : normal;
        IpcBudget.Reservation reservation =
                transferred == null
                        ? budget.acquire()
                        : budget.acquire(transferred.retainedBytes());
        boolean submitted = false;
        try {
            EncodedFrame<?> frame =
                    transferred == null
                            ? EncodedFrame.encode(
                                    message,
                                    trafficClass,
                                    limit,
                                    settings.segmentBytes,
                                    reservation)
                            : EncodedFrame.transfer(
                                    message, trafficClass, transferred, reservation);
            ctx.write(frame);
            submitted = true;
        } finally {
            // Ownership changes only after the writer has accepted the frame.
            if (!submitted) {
                reservation.close();
            }
        }
    }
}
