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

package org.apache.seatunnel.resource.process.ipc.transport;

import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.resource.process.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.resource.process.ipc.codec.OutboundFrame;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * Head of the pipeline. One thread reads the process pipe and one thread serializes writes. The
 * process owner closes its OS handles on exit, including a reader blocked in openInput.
 */
public final class IpcTransport implements IpcOutboundHandler<OutboundFrame> {
    @Override
    public Class<OutboundFrame> outboundType() {
        return OutboundFrame.class;
    }

    private final SupplierWithException<InputStream, IOException> openInput;
    private final IpcWriter writer;

    public IpcTransport(
            SupplierWithException<InputStream, IOException> openInput,
            OutputStream output,
            int maxPending) {
        this.openInput = openInput;
        this.writer = new IpcWriter(output, 2 * maxPending);
    }

    /**
     * Activates downstream handlers before opening the incoming stream on the dedicated reader. A
     * transport failure closes the channel and wakes outstanding callers.
     */
    @Override
    public void channelActive(IpcChannelHandlerContext ctx) {
        ctx.fireChannelActive();
        daemon(
                        () -> {
                            try (DataInputStream input = new DataInputStream(openInput.get())) {
                                while (!writer.isClosed()) {
                                    ctx.fireChannelRead(input);
                                }
                            } catch (Throwable cause) {
                                ctx.close(cause);
                            }
                        },
                        "job-ipc-reader")
                .start();
    }

    /**
     * Enqueues one complete frame for the single writer. No business handler writes directly to the
     * process stream.
     *
     * @param ctx channel context used to report asynchronous I/O failures
     * @param frame encoded frame ready for the pipe
     * @throws IOException if the writer cannot accept the frame
     */
    @Override
    public void write(IpcChannelHandlerContext ctx, OutboundFrame frame) throws IOException {
        writer.enqueue(frame, ctx::close);
    }

    /** Stops queued writes. The owning process releases the underlying OS handles on exit. */
    @Override
    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
        writer.close();
        ctx.fireChannelInactive(cause);
    }

    private static Thread daemon(Runnable action, String name) {
        Thread thread = new Thread(action, name);
        thread.setDaemon(true);
        return thread;
    }
}
