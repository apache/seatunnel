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

package org.apache.seatunnel.benchmark.process;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcCommand;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.transport.JobProcessReplies;
import org.apache.seatunnel.resource.process.task.TaskCommands;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

/**
 * Two real process channels on the worker transport. The JMH fork drives the executor side so
 * executor-initiated lease requests compete with checkpoint uploads on the same writer. The peer
 * handles synthetic payloads without starting a cluster, connectors or checkpoint storage.
 */
public final class JobProcessIpcFixture implements AutoCloseable {
    private static final IpcCommand<byte[], Long> DIRECT =
            IpcCommand.single(IpcMessage.MASTER, byte[].class, Long.class);
    private static final IpcCommand<byte[], Long> NESTED =
            IpcCommand.single(IpcMessage.MEMBER, byte[].class, Long.class);
    private static final IpcCommand<Long, Long> CALLBACK =
            IpcCommand.single(IpcMessage.INVOKE, Long.class, Long.class);
    private static final IpcCommand<byte[], Long> CHECKPOINT =
            IpcCommand.single(IpcMessage.CHECKPOINT_MASTER, byte[].class, Long.class);

    private final InternalSerializationService serializer;
    private final Process peer;
    private final SegmentGate gate;
    private final JobProcessChannel channel;

    /** Resolve both endpoint budgets once per trial, then wait for a complete RPC before timing. */
    public JobProcessIpcFixture(int segmentKiB) throws Exception {
        EngineConfig config = new EngineConfig();
        config.getJobProcessIpcConfig().setSegmentSizeKb(segmentKiB);
        IpcSettings settings = IpcSettings.resolve(config, 2L << 30, 1, 2L << 30);
        ProcessBuilder builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx2g",
                        "-XX:ActiveProcessorCount=4",
                        "-cp",
                        System.getProperty("java.class.path"),
                        JobProcessIpcFixture.class.getName());
        serializer = new DefaultSerializationServiceBuilder().build();
        Process launched = null;
        try {
            launched =
                    JobProcessReplies.start(builder.redirectError(ProcessBuilder.Redirect.INHERIT));
            peer = launched;
            var replies = JobProcessReplies.worker(peer);
            DataOutputStream bootstrap = new DataOutputStream(peer.getOutputStream());
            settings.write(bootstrap);
            bootstrap.flush();
            gate = new SegmentGate(peer.getOutputStream(), settings.segmentBytes());
            channel = new JobProcessChannel(serializer, replies, gate, cause -> {}, settings);
            channel.start(handlers -> handlers.addLast(CALLBACK, n -> n + 1));
            if (!channel.request(TaskCommands.LEASE).get(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Peer rejected the initial lease");
            }
        } catch (Exception | Error failure) {
            if (launched != null) {
                launched.destroyForcibly();
            }
            serializer.dispose();
            throw failure;
        }
    }

    /** Entry point for the peer JVM. Closing the parent pipe also terminates an orphaned peer. */
    public static void main(String[] args) throws Exception {
        OutputStream output = JobProcessReplies.child();
        DataInputStream input = new DataInputStream(System.in);
        IpcSettings settings = IpcSettings.read(input);
        CountDownLatch stopped = new CountDownLatch(1);
        InternalSerializationService serializer = new DefaultSerializationServiceBuilder().build();
        try (JobProcessChannel endpoint =
                new JobProcessChannel(
                        serializer, input, output, cause -> stopped.countDown(), settings)) {
            endpoint.start(
                    handlers ->
                            handlers.addLast(TaskCommands.LEASE, ignored -> true)
                                    .addLast(DIRECT, JobProcessIpcFixture::checksum)
                                    .addLast(
                                            NESTED,
                                            bytes ->
                                                    endpoint.request(CALLBACK, checksum(bytes))
                                                            .get(30, TimeUnit.SECONDS))
                                    .addLast(CHECKPOINT, JobProcessIpcFixture::checksum));
            stopped.await();
        } finally {
            serializer.dispose();
        }
    }

    private static long checksum(byte[] bytes) {
        CRC32 crc = new CRC32();
        crc.update(bytes);
        return crc.getValue();
    }

    /** Reuse the same payload and expected reply across calls without re-generating input. */
    public static final class Payload {
        private final byte[] bytes;
        private final long expected;

        public Payload(int size, int seed) {
            if (size <= 0) {
                throw new IllegalArgumentException("Payload size must be positive");
            }
            bytes = new byte[size];
            new Random(seed).nextBytes(bytes);
            expected = checksum(bytes);
        }

        private long verify(long result) {
            if (result != expected) {
                throw new IllegalStateException("Unexpected IPC checksum " + result);
            }
            return result;
        }
    }

    public long roundTrip(Payload payload) throws Exception {
        return payload.verify(channel.request(DIRECT, payload.bytes).get(30, TimeUnit.SECONDS));
    }

    public long nestedCall(Payload payload) throws Exception {
        return payload.verify(channel.request(NESTED, payload.bytes).get(30, TimeUnit.SECONDS) - 1);
    }

    public long checkpoint(Payload payload) throws Exception {
        return payload.verify(channel.request(CHECKPOINT, payload.bytes).get(30, TimeUnit.SECONDS));
    }

    /** Park the writer immediately before the first complete segment, outside the timed method. */
    public void beginUpload(Payload payload) throws Exception {
        if (payload.bytes.length <= gate.segmentBytes) {
            throw new IllegalArgumentException("Lease benchmark needs a multi-segment payload");
        }
        gate.entered = new CountDownLatch(1);
        gate.resume = new CountDownLatch(1);
        gate.armed = true;
        gate.upload = channel.request(CHECKPOINT, payload.bytes);
        CountDownLatch entered = gate.entered;
        gate.upload.whenComplete((result, error) -> entered.countDown());
        if (!gate.entered.await(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Checkpoint writer never reached the first segment");
        }
        if (gate.upload.isDone()) {
            gate.upload.join();
            throw new IllegalStateException("Checkpoint did not pass through the segment gate");
        }
    }

    /** Measure the wait behind one segment, dispatch, and the reply across the real pipe. */
    public boolean renewLease() throws Exception {
        CompletableFuture<Boolean> lease = channel.request(TaskCommands.LEASE);
        gate.resume.countDown();
        if (!lease.get(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Peer rejected the lease");
        }
        return true;
    }

    /** Finish draining the large transfer before another invocation reuses its byte budget. */
    public void finishUpload(Payload payload) throws Exception {
        gate.resume.countDown();
        payload.verify(gate.upload.get(30, TimeUnit.SECONDS));
    }

    @Override
    public void close() throws Exception {
        try {
            gate.resume.countDown();
            channel.close();
            peer.getOutputStream().close();
            if (!peer.waitFor(5, TimeUnit.SECONDS) || peer.exitValue() != 0) {
                throw new IllegalStateException("IPC peer did not shut down normally");
            }
        } finally {
            peer.destroyForcibly();
            serializer.dispose();
        }
    }

    private static final class SegmentGate extends FilterOutputStream {
        private final int segmentBytes;
        private volatile boolean armed;
        private CountDownLatch entered;
        private CountDownLatch resume = new CountDownLatch(0);
        private CompletableFuture<Long> upload;

        private SegmentGate(OutputStream out, int segmentBytes) {
            super(out);
            this.segmentBytes = segmentBytes;
        }

        @Override
        public void write(byte[] data, int offset, int length) throws IOException {
            if (armed && length == segmentBytes) {
                armed = false;
                entered.countDown();
                try {
                    if (!resume.await(30, TimeUnit.SECONDS)) {
                        throw new IOException("Lease was never enqueued");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted at IPC segment", e);
                }
            }
            out.write(data, offset, length);
        }
    }
}
