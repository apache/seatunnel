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

import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.engine.ipc.channel.IpcInboundHandler;
import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.flow.IpcInboundReservation;
import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.IntFunction;

/**
 * Reassembles one frame on the channel reader. At most one ordinary message and one single-segment
 * inserted message are being decoded at a time. The reader delivers each complete frame before
 * reading another, so it cannot accumulate a backlog of decoded payloads.
 */
public final class IpcFrameDecoder implements IpcInboundHandler<DataInputStream> {
    private final IpcFramingProfile profile;
    private final int maxMessageBytes;
    private final IntFunction<Optional<IpcBudget>> inboundBudget;
    // Confined to the reader. Interleaved frames share the enclosing stream's profile.
    private boolean profileVerified;

    /**
     * @param profile wire rules shared with the writer on this connection
     * @param maxMessageBytes local receive limit, independent of the peer's queue capacity
     * @throws IllegalArgumentException if the receive limit is smaller than one segment
     */
    public IpcFrameDecoder(IpcFramingProfile profile, int maxMessageBytes) {
        this(profile, maxMessageBytes, type -> Optional.empty());
    }

    /**
     * @param profile framing rules verified before any application frame
     * @param maxMessageBytes logical limit checked before consulting the local admission policy
     * @param inboundBudget nonblocking lookup on the reader, including for interleaved frames
     * @throws IllegalArgumentException if the receive limit is smaller than one segment
     */
    public IpcFrameDecoder(
            IpcFramingProfile profile,
            int maxMessageBytes,
            IntFunction<Optional<IpcBudget>> inboundBudget) {
        this.inboundBudget = Objects.requireNonNull(inboundBudget, "inboundBudget");
        this.profile = Objects.requireNonNull(profile, "profile");
        if (maxMessageBytes < profile.segmentBytes) {
            throw new IllegalArgumentException("Expected maxMessageBytes >= segmentBytes");
        }
        this.maxMessageBytes = maxMessageBytes;
    }

    @Override
    public Class<DataInputStream> inboundType() {
        return DataInputStream.class;
    }

    @Override
    public void channelRead(IpcChannelHandlerContext ctx, DataInputStream input) throws Exception {
        if (!profileVerified) {
            profile.verify(input);
            profileVerified = true;
        }
        IpcFrameHeader header = IpcFrameHeader.readFrom(input, maxMessageBytes);
        if (header.length > profile.segmentBytes && profile.isPriority(header.type)) {
            throw new IOException("Priority payload exceeds one IPC segment");
        }
        readFrame(ctx, input, header);
    }

    /**
     * Reserves payload capacity before allocation and releases it when dispatch returns unless the
     * handler takes ownership. Each inserted frame has its own reservation. A failed nested read
     * also unwinds the interrupted frame.
     *
     * @param ctx dispatches the buffered frame to the next handler
     * @param input positioned at the first payload byte
     * @param header validated header of an outer or inserted frame
     * @throws Exception if admission, reading or dispatch fails
     */
    private void readFrame(
            IpcChannelHandlerContext ctx, DataInputStream input, IpcFrameHeader header)
            throws Exception {
        IpcBudget pool = inboundBudget.apply(header.type).orElse(null);
        try (IpcInboundReservation reservation =
                IpcInboundReservation.acquire(pool, header.length)) {
            IpcPayload payload = readPayload(ctx, input, header.length);
            if (payload != null) {
                ctx.fireChannelRead(InboundFrame.buffered(header, payload, reservation));
            }
        }
    }

    /** Returns null if an inserted frame closes the channel before reassembly completes. */
    private IpcPayload readPayload(
            IpcChannelHandlerContext ctx, DataInputStream input, int remaining) throws Exception {
        if (remaining <= profile.segmentBytes) {
            return IpcPayload.takeOwnership(readSegment(input, remaining));
        }
        // Allocate only as segments arrive. A short control frame can be delivered before the
        // remainder of the large frame has arrived or been allocated.
        List<byte[]> segments = new ArrayList<>();
        while (remaining > 0) {
            int length = Math.min(remaining, profile.segmentBytes);
            segments.add(readSegment(input, length));
            remaining -= length;
            if (remaining > 0) {
                readBoundary(ctx, input);
                // A handler may close the channel even if the stream has buffered bytes left.
                if (ctx.isInactive()) {
                    return null;
                }
            }
        }
        return IpcPayload.takeOwnership(segments);
    }

    private static byte[] readSegment(DataInputStream input, int length) throws IOException {
        byte[] bytes = new byte[length];
        input.readFully(bytes);
        return bytes;
    }

    /** Read complete insertions until the explicit continuation marker or a synchronous close. */
    private void readBoundary(IpcChannelHandlerContext ctx, DataInputStream input)
            throws Exception {
        int inserted = 0;
        while (!ctx.isInactive()) {
            int marker = input.readUnsignedByte();
            if (marker == IpcFrameHeader.CONTINUE_PAYLOAD) {
                return;
            }
            if (marker != IpcFrameHeader.INTERLEAVED_FRAME) {
                throw new IOException("Invalid IPC segment marker " + marker);
            }
            if (inserted == profile.maxInterleavedFrames) {
                throw new IOException("IPC interleaving limit exceeded: " + inserted);
            }
            // Check the size before admission so the inserted frame cannot itself yield.
            readFrame(ctx, input, IpcFrameHeader.readFrom(input, profile.segmentBytes));
            inserted++;
        }
    }
}
