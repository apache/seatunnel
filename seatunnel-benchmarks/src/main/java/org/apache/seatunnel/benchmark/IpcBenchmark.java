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

package org.apache.seatunnel.benchmark;

import org.apache.seatunnel.benchmark.ipc.IpcBenchmarkPeer;
import org.apache.seatunnel.engine.ipc.IpcChannel;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;

import java.io.DataInputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Paths;
import java.util.Random;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

/**
 * Measures the complete trip across two JVMs, including framing, pipe I/O and a checksum receipt.
 * Each JMH thread uses one dedicated peer for the trial. Process startup and payload generation are
 * outside the measured operations.
 */
@Threads(1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class IpcBenchmark extends BenchmarkBase {
    /** Normal transfer with a small checksum response, including messages larger than a segment. */
    @Benchmark
    public long roundTrip(Connection connection, Message message) throws Exception {
        long id = connection.send(message.payload);
        return connection.receive(id, message.payload.checksum);
    }

    /** Baseline for the same priority probe without a competing transfer. */
    @Benchmark
    public long priorityIdle(Connection connection) throws Exception {
        return connection.probe();
    }

    /** The probe must overtake the large payload and receive its own acknowledgement first. */
    @Benchmark
    public long priorityDuringTransfer(Upload upload) throws Exception {
        return upload.connection.probe();
    }

    @State(Scope.Thread)
    public static class Message {
        @Param({"1024", "65536", "1048576"})
        int messageBytes;

        Payload payload;

        @Setup(Level.Trial)
        public void prepare() {
            payload = new Payload(messageBytes);
        }
    }

    /** Park the writer before the first segment and verify the large payload after each sample. */
    @State(Scope.Thread)
    public static class Upload {
        @Param({"1", "16"})
        int transferMiB;

        private Payload payload;
        private long id;

        // Inject a thread-scoped connection only once. Separate fixture parameters can create
        // different peers for setup, the measured probe and teardown.
        private Connection connection;

        @Setup(Level.Trial)
        public void prepare() {
            payload = new Payload(Math.multiplyExact(transferMiB, 1024 * 1024));
        }

        @Setup(Level.Invocation)
        public void begin(Connection connection) throws Exception {
            this.connection = connection;
            SegmentGate gate = connection.gate;
            if (payload.bytes.length <= gate.segmentBytes) {
                throw new IllegalArgumentException("The transfer must span multiple segments");
            }
            gate.arm();
            id = connection.send(payload);
            if (!gate.entered.await(30, TimeUnit.SECONDS)) {
                throw new IOException("Writer did not reach the first segment");
            }
        }

        @TearDown(Level.Invocation)
        public void finish() throws Exception {
            connection.gate.resume.countDown();
            connection.receive(id, payload.checksum);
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

    @State(Scope.Thread)
    public static class Connection {
        @Param({"64"})
        int segmentKiB;

        private final BlockingQueue<long[]> receipts = new ArrayBlockingQueue<>(4);
        private volatile Throwable failure;
        private Process peer;
        private SegmentGate gate;
        private IpcChannel channel;
        private long sequence;

        @Setup(Level.Trial)
        public void open() throws Exception {
            int segmentBytes = Math.multiplyExact(segmentKiB, 1024);
            String java = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
            peer =
                    new ProcessBuilder(
                                    java,
                                    "-cp",
                                    System.getProperty("java.class.path"),
                                    IpcBenchmarkPeer.class.getName(),
                                    Integer.toString(segmentBytes))
                            .redirectError(ProcessBuilder.Redirect.INHERIT)
                            .start();
            try {
                gate = new SegmentGate(peer.getOutputStream(), segmentBytes);
                channel =
                        new IpcChannel(
                                peer.getInputStream(),
                                gate,
                                IpcBenchmarkPeer.settings(segmentBytes),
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
                                                throw new IOException(
                                                        "Invalid IPC benchmark receipt");
                                            }
                                            long crc =
                                                    new DataInputStream(frame.payload).readLong();
                                            receipts.add(new long[] {frame.header.id, crc});
                                        }));
                probe();
            } catch (Exception | Error error) {
                peer.destroyForcibly();
                if (channel != null) {
                    channel.close();
                }
                throw error;
            }
        }

        private long send(Payload payload) throws Exception {
            long id = ++sequence;
            channel.write(
                    new OutboundFrame(id, IpcBenchmarkPeer.DATA, out -> out.write(payload.bytes)));
            return id;
        }

        private long probe() throws Exception {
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

        @TearDown(Level.Trial)
        public void close() throws Exception {
            gate.resume.countDown();
            try {
                channel.close();
                if (!peer.waitFor(5, TimeUnit.SECONDS) || peer.exitValue() != 0) {
                    throw new IOException("IPC benchmark peer did not exit cleanly");
                }
            } finally {
                peer.destroyForcibly();
            }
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
