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
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.ipc.transport.JobProcessReplies;
import org.apache.seatunnel.resource.process.task.TaskCommands;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.io.DataOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Two real process channels on the worker transport. The JMH fork drives the executor side so
 * executor-initiated lease requests compete with checkpoint uploads on the same writer. The peer
 * handles synthetic payloads without starting a cluster, connectors or checkpoint storage.
 */
public final class JobProcessIpcFixture implements AutoCloseable {
    private static final int WORKER_HEAP_MIB = 2048;

    public enum CheckpointFormat {
        BYTES,
        TASK_ACK
    }

    private final InternalSerializationService serializer;
    private final Process peer;
    private final SegmentGate gate;
    private final JobProcessChannel channel;

    /** Resolve both endpoint budgets once per trial, then wait for a complete RPC before timing. */
    public JobProcessIpcFixture(int segmentKiB, CheckpointFormat format) throws Exception {
        EngineConfig config = new EngineConfig();
        config.getJobProcessIpcConfig().setSegmentSizeKb(segmentKiB);
        IpcSettings settings =
                IpcSettings.resolve(
                        config, (long) WORKER_HEAP_MIB << 20, 1, Runtime.getRuntime().maxMemory());
        ProcessBuilder builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx" + WORKER_HEAP_MIB + "m",
                        "-XX:ActiveProcessorCount=4",
                        "-cp",
                        System.getProperty("java.class.path"),
                        JobProcessIpcPeer.class.getName());
        serializer = new DefaultSerializationServiceBuilder().build();
        Process launched = null;
        try {
            launched =
                    JobProcessReplies.start(builder.redirectError(ProcessBuilder.Redirect.INHERIT));
            peer = launched;
            var replies = JobProcessReplies.worker(peer);
            DataOutputStream bootstrap = new DataOutputStream(peer.getOutputStream());
            settings.write(bootstrap);
            bootstrap.writeBoolean(format == CheckpointFormat.TASK_ACK);
            bootstrap.flush();
            gate = new SegmentGate(peer.getOutputStream(), settings.segmentBytes());
            channel = new JobProcessChannel(serializer, replies, gate, cause -> {}, settings);
            channel.start(handlers -> handlers.addLast(JobProcessIpcPeer.CALLBACK, n -> n + 1));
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

    /** Reuse the same payload and expected reply across calls without re-generating input. */
    public static final class Payload {
        private final int size;
        private final long expected;
        private final byte[] bytes;
        private final TaskAcknowledgeOperation acknowledgement;

        public Payload(int size, int seed) {
            this(size, seed, CheckpointFormat.BYTES);
        }

        public Payload(int size, int seed, CheckpointFormat format) {
            if (size <= 0) {
                throw new IllegalArgumentException("Payload size must be positive");
            }
            this.size = size;
            byte[] data = new byte[size];
            new Random(seed).nextBytes(data);
            expected = JobProcessIpcPeer.checksum(data);
            // Retain just one copy of the state in either trial.
            bytes = format == CheckpointFormat.BYTES ? data : null;
            acknowledgement = format == CheckpointFormat.TASK_ACK ? taskAck(data, seed) : null;
        }

        private static TaskAcknowledgeOperation taskAck(byte[] data, int task) {
            int blockSize = 64 * 1024;
            List<byte[]> blocks = new ArrayList<>();
            for (int offset = 0; offset < data.length; offset += blockSize) {
                blocks.add(
                        Arrays.copyOfRange(
                                data, offset, Math.min(offset + blockSize, data.length)));
            }
            return new TaskAcknowledgeOperation(
                    new TaskLocation(new TaskGroupLocation(1L, 1, task + 1L), 0, 0),
                    new CheckpointBarrier(1L, 0L, CheckpointType.CHECKPOINT_TYPE),
                    List.of(new ActionSubtaskState(new ActionStateKey("benchmark"), 0, blocks)));
        }

        private CompletableFuture<?> upload(JobProcessChannel channel) {
            return acknowledgement == null
                    ? channel.request(JobProcessIpcPeer.CHECKPOINT, bytes)
                    : channel.request(TaskCommands.CHECKPOINT_MASTER, acknowledgement);
        }

        private long verify(long result) {
            if (result != expected) {
                throw new IllegalStateException("Unexpected IPC checksum " + result);
            }
            return result;
        }
    }

    public long roundTrip(Payload payload) throws Exception {
        return payload.verify(
                channel.request(JobProcessIpcPeer.DIRECT, payload.bytes).get(30, TimeUnit.SECONDS));
    }

    public long nestedCall(Payload payload) throws Exception {
        return payload.verify(
                channel.request(JobProcessIpcPeer.NESTED, payload.bytes).get(30, TimeUnit.SECONDS)
                        - 1);
    }

    public long checkpoint(Payload payload) throws Exception {
        return payload.verify((Long) payload.upload(channel).get(30, TimeUnit.SECONDS));
    }

    /** Park the writer immediately before the first complete segment, outside the timed method. */
    public void beginUpload(Payload payload) throws Exception {
        if (payload.size <= gate.segmentBytes) {
            throw new IllegalArgumentException("Lease benchmark needs a multi-segment payload");
        }
        gate.entered = new CountDownLatch(1);
        gate.resume = new CountDownLatch(1);
        gate.armed = true;
        gate.upload = payload.upload(channel);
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

    /** Release any paused upload only after the lease has entered the same writer. */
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
        payload.verify((Long) gate.upload.get(30, TimeUnit.SECONDS));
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
        private CompletableFuture<?> upload;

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
