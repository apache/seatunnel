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
import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;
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
import java.nio.file.Paths;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Owns one peer JVM and its full-duplex channel for each JMH thread and trial. Startup includes a
 * real probe so the first measured request always uses a ready connection. Closing the channel
 * sends EOF to the peer, which must exit cleanly before the trial can succeed.
 *
 * <p>Only the JMH thread submits frames and checks receipts. The channel reader hands off receipts
 * in wire order. Matching them by ID out of order would hide a priority probe arriving too late.
 */
@State(Scope.Thread)
public class SeaTunnelIpcEnvironmentContext {

    private static final int IO_TIMEOUT_SECONDS = 30;
    private static final int EXIT_TIMEOUT_SECONDS = 5;
    private static final long[] DISCONNECTED = new long[0];

    @Param({"64"})
    private int segmentKiB;

    private final BlockingQueue<long[]> receipts = new ArrayBlockingQueue<>(4);
    private volatile Throwable failure;
    private Process peer;
    private SegmentGate gate;
    private IpcChannel channel;
    private long sequence;

    /** Start both endpoints with the same segment size. Reserve the peer's stdout for frames. */
    @Setup(Level.Trial)
    public void setUp() throws Exception {
        if (peer != null) {
            throw new IllegalStateException("IPC benchmark peer was already started");
        }
        int segmentBytes = Math.multiplyExact(segmentKiB, 1024);
        IpcSettings settings = IpcBenchmarkPeer.settings(segmentBytes);
        String java = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
        receipts.clear();
        failure = null;
        sequence = 0;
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
            channel = new IpcChannel(peer.getInputStream(), gate, settings, this::disconnected);
            channel.start(pipeline -> pipeline.addLast((ctx, frame) -> readReceipt(frame)));
            probe();
        } catch (Exception | Error startupFailure) {
            // JMH can skip trial teardown if setup never returned.
            try {
                tearDown();
            } catch (Exception cleanupFailure) {
                startupFailure.addSuppressed(cleanupFailure);
            }
            throw startupFailure;
        }
    }

    private void readReceipt(InboundFrame frame) throws IOException {
        if (frame.header.type != IpcBenchmarkPeer.RECEIPT || frame.header.length != Long.BYTES) {
            throw new IOException("Invalid IPC benchmark receipt for frame " + frame.header.id);
        }
        long crc = new DataInputStream(frame.payload).readLong();
        receipts.add(new long[] {frame.header.id, crc});
    }

    private void disconnected(Throwable cause) {
        failure = cause;
        receipts.offer(DISCONNECTED);
    }

    int segmentBytes() {
        return gate.segmentBytes;
    }

    /** Return the frame ID after local admission. The matching receipt proves delivery. */
    long send(OutboundFrame.PayloadWriter payload) throws Exception {
        long id = ++sequence;
        channel.write(new OutboundFrame<>(id, IpcBenchmarkPeer.DATA, payload));
        return id;
    }

    /** Stop at a reproducible point before the writer can poll for an interleaved frame. */
    long beginTransfer(OutboundFrame.PayloadWriter payload) throws Exception {
        gate.arm();
        try {
            long id = send(payload);
            if (!gate.entered.await(IO_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new IOException("Writer did not reach the first segment of frame " + id);
            }
            return id;
        } catch (Exception | Error error) {
            gate.release();
            throw error;
        }
    }

    /**
     * Enqueue the empty probe before releasing a parked writer. On an idle connection the gate is
     * already open. In both cases the next receipt must identify this probe and carry the CRC32 of
     * an empty payload (zero).
     */
    long probe() throws Exception {
        long id = ++sequence;
        try {
            channel.write(new OutboundFrame<>(id, IpcBenchmarkPeer.PROBE, out -> {}));
        } finally {
            gate.release();
        }
        return expectReceipt(id, 0L);
    }

    /** Consume exactly one receipt. A later match cannot repair an ordering violation. */
    long expectReceipt(long id, long checksum) throws IOException, InterruptedException {
        long[] receipt = receipts.poll(IO_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (receipt == null || receipt == DISCONNECTED) {
            throw new IOException("No IPC receipt for frame " + id, failure);
        }
        if (receipt[0] != id) {
            throw new IOException("Expected IPC receipt for frame " + id + ", got " + receipt[0]);
        }
        if (receipt[1] != checksum) {
            throw new IOException("Invalid IPC checksum for frame " + id);
        }
        return receipt[1];
    }

    /** Release a stalled transfer, close both pipes, then verify the peer's exit status. */
    @TearDown(Level.Trial)
    public void tearDown() throws IOException, InterruptedException {
        if (peer == null) {
            return;
        }
        try {
            if (channel == null) {
                // Startup failed before the channel took ownership of the pipes.
                return;
            }
            gate.release();
            channel.close();
            if (!peer.waitFor(EXIT_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new IOException("IPC benchmark peer did not exit after the channel closed");
            }
            if (peer.exitValue() != 0) {
                throw new IOException("IPC benchmark peer exited with status " + peer.exitValue());
            }
        } finally {
            if (peer.isAlive()) {
                peer.destroyForcibly();
            }
            peer = null;
            gate = null;
            channel = null;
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

        void release() {
            resume.countDown();
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            if (armed && length == segmentBytes) {
                armed = false;
                entered.countDown();
                try {
                    if (!resume.await(IO_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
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
