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

import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.resource.process.ipc.channel.IpcInboundHandler;
import org.apache.seatunnel.resource.process.ipc.protocol.InboundFrame;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcReply;
import org.apache.seatunnel.resource.process.ipc.protocol.TrafficClass;

import com.hazelcast.internal.serialization.InternalSerializationService;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.concurrent.Semaphore;

/** Decode one frame on the reader thread. readFully handles fragmented pipe writes. */
public final class IpcFrameDecoder implements IpcInboundHandler<DataInputStream> {
    @Override
    public Class<DataInputStream> inboundType() {
        return DataInputStream.class;
    }

    private final InternalSerializationService serializer;
    private final Semaphore inboundBytes =
            new Semaphore(
                    TrafficClass.ORDINARY.maxBytes
                            + TrafficClass.CHECKPOINT.maxBytes
                            + TrafficClass.CONTROL.maxBytes);

    public IpcFrameDecoder(InternalSerializationService serializer) {
        this.serializer = serializer;
    }

    /** Decodes exactly one frame on the transport reader and transfers ownership downstream. */
    @Override
    public IpcReply<?> channelRead(IpcChannelHandlerContext ctx, DataInputStream message)
            throws Exception {
        return ctx.fireChannelRead(read(message));
    }

    /**
     * Reads one complete frame, including payloads fragmented across pipe writes.
     *
     * <p>The decoder reserves bytes before allocating a payload. On success ownership passes to the
     * caller. A short read or deserialization setup failure returns the charge immediately.
     *
     * @param input stream positioned at the next header
     * @return frame that the consumer must close after handling
     * @throws IOException if the frame is malformed, incomplete or exceeds the inbound budget
     */
    public InboundFrame read(DataInputStream input) throws IOException {
        IpcFrameHeader header = IpcFrameHeader.readFrom(input);
        if (!inboundBytes.tryAcquire(header.length)) {
            throw new IOException("IPC inbound byte limit exceeded");
        }
        try {
            byte[] payload = new byte[header.length];
            input.readFully(payload);
            return new InboundFrame(
                    header, serializer.createObjectDataInput(payload), inboundBytes);
        } catch (IOException | RuntimeException | Error failure) {
            inboundBytes.release(header.length);
            throw failure;
        }
    }
}
