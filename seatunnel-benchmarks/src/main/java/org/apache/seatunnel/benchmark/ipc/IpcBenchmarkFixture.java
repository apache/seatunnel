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
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

import java.io.DataInputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Random;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

/**
 * Drives one channel to a real peer. The reader publishes receipts in wire order, so a probe
 * overtaken by the bulk receipt fails the sample even if both checksums are correct.
 *
 * <p>Message size and competing transfer size belong to separate JMH states. Each benchmark pays
 * only for its own parameter combinations and uses a single channel throughout the trial.
 */
@State(Scope.Thread)
public class IpcBenchmarkFixture {

    private final BlockingQueue<long[]> receipts = new ArrayBlockingQueue<>(4);
    private volatile Throwable failure;
    private SegmentGate gate;
    private IpcChannel channel;
    private long sequence;

    /** Wait for a real probe receipt so JVM startup and channel activation finish before warmup. */
    @Setup(Level.Trial)
    public void setUp(SeaTunnelIpcEnvironmentContext environment) throws Exception {
        try {
            gate = new SegmentGate(environment.toPeer(), environment.settings().segmentBytes);
            channel =
                    new IpcChannel(
                            environment.fromPeer(),
                            gate,
                            environment.settings(),
                            cause -> {
                                failure = cause;
                                receipts.offer(new long[0]);
                            });
            channel.start(
                    pipeline ->
                            pipeline.addLast(
                                    (ctx, frame) -> {
                                        if (frame.header.type != IpcBenchmarkPeer.RECEIPT
                                                || frame.header.length != Long.BYTES) {
                                            throw new IOException("Invalid IPC benchmark receipt");
                                        }
                                        long crc = new DataInputStream(frame.payload).readLong();
                                        receipts.add(new long[] {frame.header.id, crc});
                                    }));
            probe();
        } catch (Exception | Error error) {
            environment.abort();
            if (channel != null) {
                channel.close();
            }
            throw error;
        }
    }

    /** Release a parked writer before closing the pipes, even when a sample failed. */
    @TearDown(Level.Trial)
    public void tearDown() {
        gate.resume.countDown();
        channel.close();
    }

    /** Send the prepared bytes and require the matching frame ID and CRC32 in the next receipt. */
    public long roundTrip(Message message) throws Exception {
        long id = send(message.payload);
        return receive(id, message.payload.checksum);
    }

    private long send(Payload payload) throws Exception {
        long id = ++sequence;
        channel.write(
                new OutboundFrame(id, IpcBenchmarkPeer.DATA, out -> out.write(payload.bytes)));
        return id;
    }

    /** Enqueue the probe before releasing any competing transfer, then wait for its receipt. */
    public long probe() throws Exception {
        long id = ++sequence;
        try {
            channel.write(new OutboundFrame(id, IpcBenchmarkPeer.PROBE, out -> {}));
        } finally {
            gate.resume.countDown();
        }
        return receive(id, 0L);
    }

    private long receive(long id, long checksum) throws Exception {
        long[] receipt = receipts.poll(30, TimeUnit.SECONDS);
        if (receipt == null || receipt.length == 0) {
            throw new IOException("No IPC receipt for frame " + id, failure);
        }
        if (receipt[0] != id || receipt[1] != checksum) {
            throw new IOException("Unexpected IPC receipt order or checksum for frame " + id);
        }
        return receipt[1];
    }

    /** Construct a reproducible payload once per trial, outside the timed round trip. */
    @State(Scope.Thread)
    public static class Message {
        @Param({"1024", "65536", "1048576"})
        private int messageBytes;

        private Payload payload;

        @Setup(Level.Trial)
        public void prepare() {
            payload = new Payload(messageBytes);
        }
    }

    /** Park the writer before the first segment and verify the large payload after each sample. */
    @State(Scope.Thread)
    public static class Upload {
        @Param({"1", "16"})
        private int transferMiB;

        private Payload payload;
        private long id;

        // Store the injected fixture once. Setup, probe and teardown must all use the same
        // thread-scoped channel or the receipt order would say nothing about priority.
        private IpcBenchmarkFixture fixture;

        @Setup(Level.Trial)
        public void setUp(IpcBenchmarkFixture fixture) {
            this.fixture = fixture;
            int bytes = Math.multiplyExact(transferMiB, 1024 * 1024);
            if (bytes <= fixture.gate.segmentBytes) {
                throw new IllegalArgumentException("The transfer must span multiple segments");
            }
            payload = new Payload(bytes);
        }

        @Setup(Level.Invocation)
        public void begin() throws Exception {
            SegmentGate gate = fixture.gate;
            gate.arm();
            id = fixture.send(payload);
            if (!gate.entered.await(30, TimeUnit.SECONDS)) {
                throw new IOException("Writer did not reach the first segment");
            }
        }

        /** Only the priority probe and its receipt are timed, just as on the idle channel. */
        public long probe() throws Exception {
            return fixture.probe();
        }

        @TearDown(Level.Invocation)
        public void finish() throws Exception {
            fixture.gate.resume.countDown();
            fixture.receive(id, payload.checksum);
        }
    }

    private static final class Payload {
        final byte[] bytes;
        final long checksum;

        Payload(int length) {
            bytes = new byte[length];
            new Random(42).nextBytes(bytes);
            CRC32 crc = new CRC32();
            crc.update(bytes);
            checksum = crc.getValue();
        }
    }

    /** Pause only the first full segment. Header writes and the priority probe must pass freely. */
    private static final class SegmentGate extends FilterOutputStream {
        private final int segmentBytes;
        private volatile boolean armed;
        private CountDownLatch entered;
        private CountDownLatch resume = new CountDownLatch(0);

        SegmentGate(OutputStream output, int segmentBytes) {
            super(output);
            this.segmentBytes = segmentBytes;
        }

        void arm() {
            entered = new CountDownLatch(1);
            resume = new CountDownLatch(1);
            armed = true;
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            if (armed && length == segmentBytes) {
                armed = false;
                entered.countDown();
                try {
                    if (!resume.await(30, TimeUnit.SECONDS)) {
                        throw new IOException("Timed out waiting for the priority probe");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted at IPC segment", interrupted);
                }
            }
            out.write(bytes, offset, length);
        }
    }
}
