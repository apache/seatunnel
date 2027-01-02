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
 * priority message are being decoded at a time. The reader delivers each complete frame before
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
     */
    public IpcFrameDecoder(IpcFramingProfile profile, int maxMessageBytes) {
        this(profile, maxMessageBytes, type -> Optional.empty());
    }

    /**
     * @param profile framing rules verified before any application frame
     * @param maxMessageBytes logical limit checked before consulting the local admission policy
     * @param inboundBudget nonblocking lookup on the reader, including for interleaved frames
     */
    public IpcFrameDecoder(
            IpcFramingProfile profile,
            int maxMessageBytes,
            IntFunction<Optional<IpcBudget>> inboundBudget) {
        this.inboundBudget = Objects.requireNonNull(inboundBudget, "inboundBudget");
        this.profile = Objects.requireNonNull(profile, "profile");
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

    // The reader owns the reservation from the first allocation until dispatch returns. A nested
    // priority frame has its own scope, so its failure also unwinds the interrupted data frame.
    private void readFrame(
            IpcChannelHandlerContext ctx, DataInputStream input, IpcFrameHeader header)
            throws Exception {
        IpcBudget pool = inboundBudget.apply(header.type).orElse(null);
        IpcBudget.Reservation reservation = pool == null ? null : pool.acquire(header.length);
        InboundFrame frame = null;
        try {
            IpcPayload payload =
                    header.length <= profile.segmentBytes
                            ? IpcPayload.takeOwnership(readSegment(input, header.length))
                            : readSegments(ctx, input, header.length);
            if (payload != null) {
                frame = InboundFrame.buffered(header, payload, reservation);
                ctx.fireChannelRead(frame);
            }
        } finally {
            if (reservation != null) {
                if (frame == null) {
                    reservation.close();
                } else {
                    frame.releaseUnclaimed();
                }
            }
        }
    }

    private IpcPayload readSegments(
            IpcChannelHandlerContext ctx, DataInputStream input, int remaining) throws Exception {
        // Allocate only as segments arrive. A short control frame can be delivered before the
        // remainder of the large frame has arrived or been allocated.
        List<byte[]> segments = new ArrayList<>();
        while (remaining > 0) {
            int length = Math.min(remaining, profile.segmentBytes);
            segments.add(readSegment(input, length));
            remaining -= length;
            if (remaining > 0) {
                readBoundary(ctx, input);
                // A priority handler can close the channel synchronously. Some streams still
                // return buffered bytes after close, so EOF cannot signal that we must stop.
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

    private void readBoundary(IpcChannelHandlerContext ctx, DataInputStream input)
            throws Exception {
        int marker = input.readUnsignedByte();
        if (marker == IpcFrameHeader.CONTINUE_PAYLOAD) {
            return;
        }
        if (marker != IpcFrameHeader.INTERLEAVED_FRAME) {
            throw new IOException("Invalid IPC segment marker " + marker);
        }
        // Validate the one-segment limit before admission. The nested read cannot itself yield.
        IpcFrameHeader header = IpcFrameHeader.readFrom(input, profile.segmentBytes);
        if (!profile.isPriority(header.type)) {
            throw new IOException("Unexpected interleaved IPC type " + header.type);
        }
        readFrame(ctx, input, header);
    }
}
