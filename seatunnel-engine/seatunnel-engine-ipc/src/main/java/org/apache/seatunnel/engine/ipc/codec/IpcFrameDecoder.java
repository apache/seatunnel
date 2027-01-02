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
import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Reassembles one frame on the channel reader. At most one ordinary message and one single-segment
 * priority message are being decoded at a time. The reader delivers each complete frame before
 * reading another, so it cannot accumulate a backlog of decoded payloads.
 */
public final class IpcFrameDecoder implements IpcInboundHandler<DataInputStream> {
    private final IpcFramingProfile profile;
    private final int maxMessageBytes;
    // Confined to the reader. Interleaved frames share the enclosing stream's profile.
    private boolean profileVerified;

    /**
     * @param profile wire rules shared with the writer on this connection
     * @param maxMessageBytes local receive limit, independent of the peer's queue capacity
     */
    public IpcFrameDecoder(IpcFramingProfile profile, int maxMessageBytes) {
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
        if (header.length <= profile.segmentBytes) {
            ctx.fireChannelRead(readSingleSegment(input, header));
            return;
        }
        if (profile.isPriority(header.type)) {
            throw new IOException("Priority payload exceeds one IPC segment");
        }

        // Allocate only as segments arrive. A short control frame can be delivered before the
        // remainder of the large frame has arrived or been allocated.
        List<byte[]> segments = new ArrayList<>();
        int remaining = header.length;
        while (remaining > 0) {
            int length = Math.min(remaining, profile.segmentBytes);
            segments.add(readSegment(input, length));
            remaining -= length;
            if (remaining > 0) {
                readBoundary(ctx, input);
                // A priority handler can close the channel synchronously. Some streams still
                // return buffered bytes after close, so EOF cannot signal that we must stop.
                if (ctx.isInactive()) {
                    return;
                }
            }
        }
        ctx.fireChannelRead(InboundFrame.buffered(header, IpcPayload.takeOwnership(segments)));
    }

    private static InboundFrame readSingleSegment(DataInputStream input, IpcFrameHeader header)
            throws IOException {
        return InboundFrame.buffered(
                header, IpcPayload.takeOwnership(readSegment(input, header.length)));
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
        // Read a single segment directly. Recursing into channelRead would allow nested frames
        // to defeat both the memory bound and the ordering of normal messages.
        IpcFrameHeader header = IpcFrameHeader.readFrom(input, profile.segmentBytes);
        if (!profile.isPriority(header.type)) {
            throw new IOException("Unexpected interleaved IPC type " + header.type);
        }
        ctx.fireChannelRead(readSingleSegment(input, header));
    }
}
