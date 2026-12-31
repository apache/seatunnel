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
import org.apache.seatunnel.resource.process.ipc.channel.IpcInboundHandler;
import org.apache.seatunnel.resource.process.ipc.protocol.InboundFrame;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcReply;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.ObjectDataInputStream;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.SequenceInputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Semaphore;

/** Decode one frame on the reader thread. readFully handles fragmented pipe writes. */
public final class IpcFrameDecoder implements IpcInboundHandler<DataInputStream> {
    @Override
    public Class<DataInputStream> inboundType() {
        return DataInputStream.class;
    }

    private final InternalSerializationService serializer;
    private final IpcSettings settings;
    private final Semaphore inboundBytes;

    public IpcFrameDecoder(InternalSerializationService serializer) {
        this(serializer, IpcSettings.defaults());
    }

    public IpcFrameDecoder(InternalSerializationService serializer, IpcSettings settings) {
        this.serializer = serializer;
        this.settings = settings;
        this.inboundBytes = new Semaphore(settings.inboundLimit());
    }

    public int usedBytes() {
        return settings.inboundLimit() - inboundBytes.availablePermits();
    }

    public boolean underPressure() {
        return usedBytes() >= settings.inboundLimit() * settings.byteRatio();
    }

    /** Decodes exactly one frame on the transport reader and transfers ownership downstream. */
    @Override
    public IpcReply<?> channelRead(IpcChannelHandlerContext ctx, DataInputStream message)
            throws Exception {
        return ctx.fireChannelRead(
                read(message, IpcFrameHeader.readFrom(message, settings.maxMessageBytes()), ctx));
    }

    /**
     * Reads a standalone frame. Interleaved messages require the channel pipeline.
     *
     * <p>The decoder reserves bytes before allocating a payload. On success ownership passes to the
     * caller. A short read or deserialization setup failure returns the charge immediately.
     *
     * @param input stream positioned at the next header
     * @return frame that the consumer must close after handling
     * @throws IOException if the frame is malformed, incomplete or exceeds the inbound budget
     */
    public InboundFrame read(DataInputStream input) throws IOException {
        return read(input, IpcFrameHeader.readFrom(input, settings.maxMessageBytes()), null);
    }

    private InboundFrame read(
            DataInputStream input, IpcFrameHeader header, IpcChannelHandlerContext ctx)
            throws IOException {
        if (!inboundBytes.tryAcquire(header.length)) {
            throw new IOException("IPC inbound byte limit exceeded");
        }
        try {
            int segmentSize = settings.segmentBytes();
            if (header.length <= segmentSize) {
                byte[] payload = new byte[header.length];
                input.readFully(payload);
                return new InboundFrame(
                        header, serializer.createObjectDataInput(payload), inboundBytes);
            }

            // The first renewal can pass before the rest of a large checkpoint is allocated.
            List<ByteArrayInputStream> segments = new ArrayList<>();
            int remaining = header.length;
            while (remaining > 0) {
                byte[] segment = new byte[Math.min(remaining, segmentSize)];
                input.readFully(segment);
                segments.add(new ByteArrayInputStream(segment));
                remaining -= segment.length;
                if (remaining > 0) {
                    readBoundary(input, ctx);
                }
            }
            SequenceInputStream payload =
                    new SequenceInputStream(Collections.enumeration(segments));
            return new InboundFrame(
                    header, new ObjectDataInputStream(payload, serializer), inboundBytes);
        } catch (IOException | RuntimeException | Error failure) {
            inboundBytes.release(header.length);
            throw failure;
        }
    }

    /** An inserted frame must be complete and bounded. Never recurse into a second transfer. */
    private void readBoundary(DataInputStream input, IpcChannelHandlerContext ctx)
            throws IOException {
        int marker = input.readUnsignedByte();
        if (marker == IpcFrameHeader.CONTINUE_PAYLOAD) {
            return;
        }
        if (marker != IpcFrameHeader.INTERLEAVED_FRAME || ctx == null) {
            throw new IOException("Invalid IPC segment boundary " + marker);
        }
        IpcFrameHeader header = IpcFrameHeader.readFrom(input, settings.maxMessageBytes());
        if (header.length > settings.segmentBytes()
                || (header.type != IpcMessage.LEASE && !header.type.isReply())) {
            throw new IOException("Invalid interleaved IPC frame " + header.type);
        }
        try {
            ctx.fireChannelRead(read(input, header, null));
        } catch (Exception failure) {
            throw new IOException("Cannot deliver interleaved IPC frame", failure);
        }
    }
}
