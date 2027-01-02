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

package org.apache.seatunnel.benchmark.ipc;

import org.apache.seatunnel.engine.ipc.IpcChannel;
import org.apache.seatunnel.engine.ipc.IpcSettings;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.zip.CRC32;

/**
 * The second JVM in the transport benchmark. Only the benchmark knows the message types and
 * acknowledgement format. Standard output is reserved for framed bytes, diagnostics go to stderr.
 */
public final class IpcBenchmarkPeer {
    /** A normal payload that may span many segments. */
    public static final int DATA = 1;

    /** A small frame allowed to interrupt the transfer of DATA. */
    public static final int PROBE = 2;

    /** A fixed-size checksum returned for either type. */
    public static final int RECEIPT = 3;

    private IpcBenchmarkPeer() {}

    /**
     * Both JVMs use the same V1 profile so the probe can interrupt a segmented transfer.
     *
     * @param segmentBytes size of a single transmission segment
     * @return the settings used for this trial
     */
    public static IpcSettings settings(int segmentBytes) {
        IpcFramingProfile profile =
                IpcFramingProfile.builder()
                        .segmentBytes(segmentBytes)
                        .priorityTypes(type -> type == PROBE)
                        .build();
        return IpcSettings.builder()
                .framingProfile(profile)
                .maxMessageBytes(64 << 20)
                .maxPending(4)
                .maxQueuedBytes(64 << 20)
                .build();
    }

    /**
     * Reads complete frames until the parent closes its output. Only the checksum travels back so
     * the large-transfer measurement includes a single copy of the payload on the wire.
     *
     * @param args segment size in bytes
     * @throws Exception on a protocol or transport failure
     */
    public static void main(String[] args) throws Exception {
        CompletableFuture<Throwable> stopped = new CompletableFuture<>();
        byte[] scratch = new byte[8192];
        try (IpcChannel channel =
                new IpcChannel(
                        System.in,
                        new FileOutputStream(FileDescriptor.out),
                        settings(Integer.parseInt(args[0])),
                        stopped::complete)) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(
                                    (ctx, frame) -> {
                                        if (frame.header.type != DATA
                                                && frame.header.type != PROBE) {
                                            throw new IOException(
                                                    "Unknown benchmark frame " + frame.header.type);
                                        }
                                        CRC32 crc = new CRC32();
                                        int count;
                                        while ((count = frame.payload.read(scratch)) != -1) {
                                            crc.update(scratch, 0, count);
                                        }
                                        ctx.write(
                                                new OutboundFrame<>(
                                                        frame.header.id,
                                                        RECEIPT,
                                                        out ->
                                                                new DataOutputStream(out)
                                                                        .writeLong(
                                                                                crc.getValue())));
                                    }));
            Throwable cause = stopped.get();
            if (!(cause instanceof EOFException)) {
                throw new IOException("IPC benchmark peer disconnected", cause);
            }
        }
    }
}
