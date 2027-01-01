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

package org.apache.seatunnel.engine.server.process.ipc;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointPlan;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskRuntimeGateway.TerminalMetricsTooLarge;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises transport isolation without starting a cluster or a job JVM. */
class JobProcessChannelTest {
    private final InternalSerializationService serializer =
            (InternalSerializationService) new DefaultSerializationServiceBuilder().build();

    @AfterEach
    void closeSerializer() {
        serializer.dispose();
    }

    /** Prevent physical delivery in both directions until the test releases the decoders. */
    public static final class SlowReply implements DataSerializable {
        private static CountDownLatch decoding;
        private static CountDownLatch resume;

        @Override
        public void writeData(ObjectDataOutput out) throws IOException {
            out.writeByteArray(new byte[1024 * 1024]);
        }

        @Override
        public void readData(ObjectDataInput in) throws IOException {
            decoding.countDown();
            try {
                if (!resume.await(15, TimeUnit.SECONDS)) {
                    throw new IOException("Reply decoder was not released");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException(interrupted);
            }
            in.readByteArray();
        }
    }

    /** Neither a truncated page nor a missing page boundary may dispatch the enclosing frame. */
    @Test
    @Timeout(15)
    void aTruncatedFrameReturnsItsWholeReservation() throws Exception {
        int page = IpcFrame.PAGE;
        var bytes = new ByteArrayOutputStream();
        try (var frame = new DataOutputStream(bytes)) {
            frame.writeInt(3 * page);
            frame.write(new byte[page]);
            frame.writeInt(0);
            frame.write(new byte[page]);
            frame.writeInt(0);
            frame.write(new byte[page]);
        }
        for (int end : List.of(5, Integer.BYTES + page, page + 64, bytes.size() - 1)) {
            var disconnected = new CompletableFuture<Throwable>();
            var dispatched = new AtomicBoolean();
            var input = new ByteArrayInputStream(bytes.toByteArray(), 0, end);
            try (var channel =
                    new JobProcessChannel(
                            serializer,
                            input,
                            OutputStream.nullOutputStream(),
                            disconnected::complete)) {
                var budget = inboundBudget(channel);
                int initial = budget.availablePermits();
                channel.start((command, data) -> dispatched.getAndSet(true));
                assertTrue(disconnected.get(3, TimeUnit.SECONDS) instanceof EOFException);
                assertFalse(dispatched.get());
                assertEquals(initial, budget.availablePermits());
            }
        }
    }

    @Test
    @Timeout(15)
    void disconnectReleasesQueuedFramesWithoutDispatchingTheirCommands() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch hold = new CountDownLatch(1);
        var handled = new java.util.concurrent.atomic.AtomicInteger();
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedOutputStream upload = new PipedOutputStream(requests);
                var worker =
                        new JobProcessChannel(
                                serializer,
                                requests,
                                java.io.OutputStream.nullOutputStream(),
                                e -> {});
                var child =
                        new JobProcessChannel(
                                serializer,
                                java.io.InputStream.nullInputStream(),
                                upload,
                                e -> {})) {
            var budget = inboundBudget(worker);
            int initial = budget.availablePermits();
            worker.start(
                    (command, data) -> {
                        handled.incrementAndGet();
                        entered.countDown();
                        hold.await();
                        return null;
                    });
            child.request("cancel", new byte[4096]);
            child.request("cancel", new byte[4096]);
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            await().atMost(3, TimeUnit.SECONDS)
                    .until(() -> initial - budget.availablePermits() >= 8192);
            worker.close();
            await().atMost(3, TimeUnit.SECONDS).until(() -> budget.availablePermits() == initial);
            assertEquals(1, handled.get());
        } finally {
            hold.countDown();
        }
    }

    private static java.util.concurrent.Semaphore inboundBudget(JobProcessChannel channel)
            throws Exception {
        return byteBudget(channel, "inboundBytes");
    }

    private static java.util.concurrent.Semaphore byteBudget(JobProcessChannel channel, String name)
            throws Exception {
        var field = JobProcessChannel.class.getDeclaredField(name);
        field.setAccessible(true);
        return (java.util.concurrent.Semaphore) field.get(channel);
    }

    @Test
    @Timeout(20)
    void nextFrameGivesLeasePriorityWithoutInterleavingTheCurrentFrame() throws Exception {
        try (PipedInputStream pipe = new PipedInputStream(Integer.BYTES);
                PipedOutputStream output = new PipedOutputStream(pipe);
                var input = new java.io.DataInputStream(pipe);
                var channel =
                        new JobProcessChannel(
                                serializer,
                                java.io.InputStream.nullInputStream(),
                                output,
                                e -> {})) {
            channel.request("first", 1);
            await().atMost(3, TimeUnit.SECONDS).until(() -> pipe.available() == Integer.BYTES);
            channel.request("ordinary", 2);
            channel.request(JobProcessChannel.CHECKPOINT_CALLBACK, 3);
            channel.request("lease", 4);
            for (String expected :
                    List.of("first", "lease", JobProcessChannel.CHECKPOINT_CALLBACK, "ordinary")) {
                var frame = serializer.createObjectDataInput(input.readNBytes(input.readInt()));
                long id = frame.readLong();
                assertEquals(expected, frame.readString());
                assertEquals(id, frame.<Integer>readObject().longValue());
            }
        }
    }

    @Test
    @Timeout(20)
    void disconnectCannotRunUserContinuationsOnTheReader() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        var callback = new java.util.concurrent.CompletableFuture<String>();
        try (PipedInputStream pipe = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(pipe);
                var channel =
                        new JobProcessChannel(
                                serializer,
                                pipe,
                                java.io.OutputStream.nullOutputStream(),
                                e -> {})) {
            channel.request("ordinary")
                    .whenComplete(
                            (value, failure) -> {
                                callback.complete(Thread.currentThread().getName());
                                try {
                                    release.await(10, TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                            });
            var lease = channel.request("lease");
            channel.start((command, data) -> null);
            peer.close();
            assertFalse(callback.get(3, TimeUnit.SECONDS).contains("job-ipc-reader"));
            assertThrows(ExecutionException.class, () -> lease.get(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(15)
    void controlErrorsDoNotDisconnectHealthyGroups() throws Exception {
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedInputStream replies = new PipedInputStream(128 * 1024);
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, requests, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, replies, upload, e -> {})) {
            worker.start(
                    (command, data) -> {
                        int length = data.readObject();
                        if (length > 0) {
                            throw new IOException("x".repeat(length));
                        }
                        return true;
                    });
            child.start((command, data) -> true);
            for (String command :
                    List.of("lease", "cancel", "status", "shutdown", JobProcessChannel.TERMINAL)) {
                for (int length : new int[] {512, 2048, 31 * 1024, 32 * 1024}) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> child.request(command, length).get(5, TimeUnit.SECONDS));
                    assertEquals(
                            length < 32 * 1024
                                    ? new IOException("x".repeat(length)).toString()
                                    : "Job IPC error detail truncated",
                            failure.getCause().getMessage());
                    assertTrue(child.<Boolean>request(command, 0).get(5, TimeUnit.SECONDS));
                }
            }
        }
    }

    @Test
    @Timeout(30)
    void cancellationAndStatusBurstsWaitOutsideTheTransport() throws Exception {
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedInputStream replies = new PipedInputStream(128 * 1024);
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, requests, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, replies, upload, e -> {})) {
            List<CompletableFuture<Integer>> cancels = new ArrayList<>();
            List<CompletableFuture<Integer>> updates = new ArrayList<>();
            var workerCommands = new TaskIpc(worker);
            var childCommands = new TaskIpc(child);
            // A small terminal and the first FAILING now fill both status slots.
            for (int i = 0; i < 32; i++) {
                cancels.add(workerCommands.sendControl("cancel", i));
                updates.add(childCommands.sendControl("status", i));
            }
            // The terminal is behind A on the wire. B starts from A's completion callback.
            var terminal = child.request(JobProcessChannel.TERMINAL, 42);
            worker.start((command, data) -> data.readObject());
            child.start((command, data) -> data.readObject());
            assertEquals(7, child.<Integer>request("lease", 7).get(3, TimeUnit.SECONDS));
            assertEquals(42, terminal.get(3, TimeUnit.SECONDS));
            for (int i = 0; i < 32; i++) {
                assertEquals(i, cancels.get(i).get(3, TimeUnit.SECONDS));
                assertEquals(i, updates.get(i).get(3, TimeUnit.SECONDS));
            }
        }
    }

    /**
     * Withhold both cancellation credits after delivery. A third cancel must stay queued while a
     * lease passes, then be sent once when the first credit arrives.
     */
    @Test
    @Timeout(15)
    void delayedCreditsDoNotFailCancellationOrBlockLeases() throws Exception {
        try (var requests = new PipedInputStream(4096);
                var upload = new PipedOutputStream(requests);
                var replies = new PipedInputStream(4096);
                var peer = new DataOutputStream(new PipedOutputStream(replies));
                var input = new DataInputStream(requests);
                var worker = new JobProcessChannel(serializer, replies, upload, ignored -> {})) {
            worker.start((command, data) -> null);
            var commands = new TaskIpc(worker);
            var first = commands.sendControl("cancel", 1);
            int length = input.readInt();
            long id = readRequest(input, length, "cancel", 1);
            signal(peer, id, "response", length);
            first.get(3, TimeUnit.SECONDS);
            var second = commands.sendControl("cancel", 2);
            int secondLength = input.readInt();
            long secondId = readRequest(input, secondLength, "cancel", 2);
            signal(peer, secondId, "response", secondLength);
            second.get(3, TimeUnit.SECONDS);

            var third = commands.sendControl("cancel", 3);
            var lease = worker.request("lease", 4);
            int leaseLength = input.readInt();
            long leaseId = readRequest(input, leaseLength, "lease", 4);
            signal(peer, leaseId, "credit-return", leaseLength, "lease");
            signal(peer, leaseId, "response", leaseLength);
            lease.get(3, TimeUnit.SECONDS);
            assertFalse(third.isDone());
            assertEquals(0, input.available());

            signal(peer, id, "credit-return", length, "cancel");
            int thirdLength = input.readInt();
            long thirdId = readRequest(input, thirdLength, "cancel", 3);
            signal(peer, secondId, "credit-return", secondLength, "cancel");
            signal(peer, thirdId, "credit-return", thirdLength, "cancel");
            signal(peer, thirdId, "response", thirdLength);
            third.get(3, TimeUnit.SECONDS);
            assertFalse(worker.isClosed());
            assertEquals(0, input.available());
        }
    }

    /**
     * Once a cancellation reaches the pipe a missing reply does not prove rejection. Retire the
     * late reply without retrying the same cancellation.
     */
    @Test
    @Timeout(15)
    void cancellationWithUnknownOutcomeIsNeverRetried() throws Exception {
        try (var requests = new PipedInputStream(4096);
                var upload = new PipedOutputStream(requests);
                var replies = new PipedInputStream(4096);
                var peer = new DataOutputStream(new PipedOutputStream(replies));
                var input = new DataInputStream(requests);
                var worker =
                        new JobProcessChannel(
                                serializer, () -> replies, upload, ignored -> {}, 500)) {
            worker.start((command, data) -> null);
            var commands = new TaskIpc(worker);
            var first = commands.sendControl("cancel", 1);
            int length = input.readInt();
            long id = readRequest(input, length, "cancel", 1);
            var failure =
                    assertThrows(ExecutionException.class, () -> first.get(3, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof TimeoutException);
            signal(peer, id, "credit-return", length, "cancel");
            signal(peer, id, "response", length);
            var next = commands.sendControl("cancel", 2);
            int nextLength = input.readInt();
            long nextId = readRequest(input, nextLength, "cancel", 2);
            signal(peer, nextId, "credit-return", nextLength, "cancel");
            signal(peer, nextId, "response", nextLength);
            next.get(3, TimeUnit.SECONDS);
            assertEquals(0, input.available());
        }
    }

    @Test
    void largeFailureDetailsRespectTheControlBudgetWithoutSplittingCharacters() throws Exception {
        var group = new TaskGroupLocation(21L, 2, 3L);
        for (String detail :
                List.of("x".repeat(81920), "故障".repeat(40960), "a" + "🚀".repeat(25000))) {
            var original =
                    new TaskExecutionState(
                            group, ExecutionState.FAILING, "IOException: " + detail, 43L);
            var bounded = TaskIpc.statusForWire(original);
            assertEquals(group, bounded.getTaskGroupLocation());
            assertEquals(43L, bounded.getExecutionId());
            assertEquals(original.getExecutionState(), bounded.getExecutionState());
            assertTrue(bounded.getThrowableMsg().startsWith("IOException: "));
            assertTrue(bounded.getThrowableMsg().endsWith(" [truncated]"));
            assertTrue(StandardCharsets.UTF_8.newEncoder().canEncode(bounded.getThrowableMsg()));
            assertTrue(serializer.toBytes(bounded).length < 64 * 1024);
            assertTrue(original.getThrowableMsg().length() > bounded.getThrowableMsg().length());
        }
    }

    /**
     * A reader can return its splits before the enumerator has restored. Each state fits the
     * channel, but together they exceed its checkpoint budget. The split handler waits for the
     * enumerator's restore just as SourceSplitEnumeratorTask.getSplitSerializer() does.
     */
    @Test
    @Timeout(30)
    void earlyReaderDoesNotBlockItsEnumeratorsRestore() throws Exception {
        restoreBeforeEnumeratorOpens(1);
    }

    /**
     * The second 2.5 MiB reader would time out in five seconds if the first held its frame during
     * the eight-second wait. A sibling must still be able to send a large ACK.
     */
    @Test
    @Timeout(45)
    void twoLargeReadersWaitWithoutHoldingCheckpointCredits() throws Exception {
        restoreBeforeEnumeratorOpens(2);
    }

    private void restoreBeforeEnumeratorOpens(int readers) throws Exception {
        // A 512 MiB Worker shares half its heap across eight jobs with 192 MiB child heaps.
        int frame = IpcBudget.worker(256L << 20, 8, 192L << 20).frame;
        assertEquals(4 << 20, frame);
        var location = new TaskLocation(new TaskGroupLocation(73L, 1, 1L), 0L, 0);
        var local = new Address("127.0.0.1", 5801);
        var state =
                new ActionSubtaskState(
                        new ActionStateKey("source"),
                        CheckpointPlan.COORDINATOR_INDEX,
                        List.of(new byte[frame * 5 / 8]));
        var restore = new NotifyTaskRestoreOperation(location, List.of(state));
        var waiting = new CountDownLatch(readers);
        var restored = new CountDownLatch(1);
        var delivered = new java.util.concurrent.atomic.AtomicInteger();
        var source = Executors.newFixedThreadPool(readers);
        try (var requests = new PipedInputStream(128 * 1024);
                var replies = new PipedInputStream(128 * 1024);
                var upload = new PipedOutputStream(requests);
                var download = new PipedOutputStream(replies);
                var worker = new JobProcessChannel(serializer, requests, download, ignored -> {});
                var child = new JobProcessChannel(serializer, replies, upload, ignored -> {})) {
            worker.negotiate(frame);
            child.negotiate(frame);
            var parent = new TaskIpc(worker);
            var commands = new TaskIpc(child);
            var budgets = new java.util.HashMap<java.util.concurrent.Semaphore, Integer>();
            for (var channel : List.of(worker, child)) {
                for (String name :
                        List.of(
                                "inboundBytes",
                                "ordinaryOutboundBytes",
                                "checkpointOutboundBytes",
                                "leaseOutboundBytes")) {
                    var budget = byteBudget(channel, name);
                    budgets.put(budget, budget.availablePermits());
                }
            }
            worker.start(
                    (command, data) -> {
                        if ("lease".equals(command)) {
                            return true;
                        }
                        if (JobProcessChannel.CHECKPOINT_MASTER.equals(command)) {
                            return data.<byte[]>readObject().length;
                        }
                        assertEquals("member", command);
                        RestoredSplitOperation returned = data.readObject();
                        assertEquals(local, data.readObject());
                        if (!returned.isReadinessCheck()) {
                            assertEquals(0L, restored.getCount());
                            assertEquals(41L, returned.getExpectedExecutionId().longValue());
                        }
                        Object result =
                                parent.invoke(returned, local, 41L).get(15, TimeUnit.SECONDS);
                        if (returned.isReadinessCheck()) {
                            // Remote Workers reply through the original Hazelcast operation.
                            assertEquals(result, returned.getResponse());
                        }
                        return result;
                    });
            child.start(
                    (command, data) -> {
                        if (JobProcessChannel.CHECKPOINT_CALLBACK.equals(command)) {
                            NotifyTaskRestoreOperation callback = data.readObject();
                            assertEquals(location, callback.getTaskLocation());
                            restored.countDown();
                            return null;
                        }
                        if (TaskIpc.AWAIT_ENUMERATOR.equals(command)) {
                            assertEquals(location, data.readObject());
                            assertEquals(41L, data.<Long>readObject().longValue());
                            waiting.countDown();
                            assertTrue(restored.await(15, TimeUnit.SECONDS));
                            return 41L;
                        }
                        assertEquals("invoke", command);
                        RestoredSplitOperation returned = data.readObject();
                        assertEquals(location, returned.getTaskLocation());
                        assertEquals(local, data.readObject());
                        assertEquals(41L, data.<Long>readObject().longValue());
                        assertEquals(41L, returned.getExpectedExecutionId().longValue());
                        assertTrue(restored.await(15, TimeUnit.SECONDS));
                        delivered.incrementAndGet();
                        return true;
                    });
            List<Future<Boolean>> pending = new ArrayList<>();
            for (int index = 0; index < readers; index++) {
                var splits =
                        new RestoredSplitOperation(
                                location, List.of(new byte[frame * 5 / 8]), index);
                pending.add(
                        source.submit(
                                () ->
                                        commands.<Boolean>sendToMember(splits, local)
                                                .get(15, TimeUnit.SECONDS)));
            }
            assertTrue(waiting.await(5, TimeUnit.SECONDS));
            if (readers > 1) {
                assertFalse(restored.await(8, TimeUnit.SECONDS));
                int size = frame * 5 / 8;
                assertEquals(
                        size,
                        child.<Integer>request(JobProcessChannel.CHECKPOINT_MASTER, new byte[size])
                                .get(3, TimeUnit.SECONDS)
                                .intValue());
            }
            for (var reader : pending) {
                assertFalse(reader.isDone());
            }
            assertEquals(0, delivered.get());
            assertTrue(child.<Boolean>request("lease").get(3, TimeUnit.SECONDS));
            worker.request(JobProcessChannel.CHECKPOINT_CALLBACK, restore, local)
                    .get(10, TimeUnit.SECONDS);
            for (var reader : pending) {
                assertTrue(reader.get(5, TimeUnit.SECONDS));
            }
            assertEquals(readers, delivered.get());
            assertTrue(child.<Boolean>request("lease").get(3, TimeUnit.SECONDS));
            await().atMost(3, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    budgets.entrySet().stream()
                                            .allMatch(
                                                    e ->
                                                            e.getKey().availablePermits()
                                                                    == e.getValue()));
        } finally {
            restored.countDown();
            source.shutdownNow();
        }
    }

    /**
     * A reply from a replacement at the same location must never authorize the payload. Repeated
     * failures must leave all split permits available.
     */
    @Test
    @Timeout(15)
    void staleEnumeratorResponseCannotAdmitRestoredSplits() throws Exception {
        var target = new TaskLocation(new TaskGroupLocation(74L, 1, 1L), 0L, 0);
        var splits = new RestoredSplitOperation(target, List.of(new byte[10]), 0);
        var local = new Address("127.0.0.1", 5801);
        var dispatched = new AtomicBoolean();
        try (var requests = new PipedInputStream(4096);
                var replies = new PipedInputStream(4096);
                var upload = new PipedOutputStream(requests);
                var download = new PipedOutputStream(replies);
                var worker = new JobProcessChannel(serializer, requests, download, ignored -> {});
                var child = new JobProcessChannel(serializer, replies, upload, ignored -> {})) {
            worker.start((command, data) -> null);
            child.start(
                    (command, data) -> {
                        if (TaskIpc.AWAIT_ENUMERATOR.equals(command)) {
                            assertEquals(target, data.readObject());
                            return 42L;
                        }
                        dispatched.set(true);
                        return true;
                    });
            var commands = new TaskIpc(worker);
            for (int attempt = 0; attempt < 9; attempt++) {
                assertThrows(
                        IllegalStateException.class, () -> commands.invoke(splits, local, 41L));
            }
            assertFalse(dispatched.get());
            // The target changed after the first hop. Never bind a second time.
            assertThrows(
                    IllegalStateException.class,
                    () -> commands.invoke(splits.forExecution(41L), local, 42L));
            assertFalse(dispatched.get());
            assertEquals(
                    Boolean.TRUE, commands.invoke(splits, local, 42L).get(3, TimeUnit.SECONDS));
            assertTrue(dispatched.get());
        }
    }

    @Test
    @Timeout(45)
    void negotiatedLimitIncludesEnvelopeAndRejectsOneExtraByteWithoutDisconnect() throws Exception {
        for (int heap : new int[] {192, 256, 512}) {
            IpcBudget budget = IpcBudget.child((long) heap << 20);
            assertTrue(budget.charge <= (long) heap * 1024 * 1024 * 3 / 4);
            try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                    PipedInputStream replies = new PipedInputStream(128 * 1024);
                    PipedOutputStream upload = new PipedOutputStream(requests);
                    PipedOutputStream download = new PipedOutputStream(replies);
                    JobProcessChannel worker =
                            new JobProcessChannel(serializer, requests, download, e -> {});
                    JobProcessChannel child =
                            new JobProcessChannel(serializer, replies, upload, e -> {})) {
                worker.negotiate(budget.frame);
                child.negotiate(budget.frame);
                assertThrows(IOException.class, () -> child.negotiate(budget.frame));
                var deliveries = new CopyOnWriteArrayList<Integer>();
                worker.start(
                        (command, data) -> {
                            if ("lease".equals(command)) {
                                return true;
                            }
                            byte[] body = data.readObject();
                            deliveries.add(body.length);
                            return null;
                        });
                child.start((command, data) -> null);
                var commands = new TaskIpc(child);
                byte[] legal = maximumPayload(JobProcessChannel.TERMINAL, budget.frame);
                commands.handOffTerminal(legal);
                TerminalMetricsTooLarge failure =
                        assertThrows(
                                TerminalMetricsTooLarge.class,
                                () -> commands.handOffTerminal(new byte[legal.length + 1]));
                assertTrue(failure.getMessage().contains(Integer.toString(budget.frame)));
                assertTrue(child.<Boolean>request("lease").get(5, TimeUnit.SECONDS));
                commands.handOffTerminal(new byte[40]);
                assertEquals(List.of(legal.length, 40), deliveries);
            }
        }
    }

    @Test
    @Timeout(30)
    void onlyARealFrameLimitCanDiscardFinalMetrics() throws Exception {
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedInputStream replies = new PipedInputStream(128 * 1024);
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, requests, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, replies, upload, e -> {})) {
            var deliveries = new CopyOnWriteArrayList<String>();
            worker.start(
                    (command, data) -> {
                        byte[] body = data.readObject();
                        deliveries.add(command + "/" + body.length);
                        return null;
                    });
            child.start((command, input) -> null);
            var commands = new TaskIpc(child);
            // Count the envelope too. The shared reply window is acquired just after one page.
            byte[] lastSmall = maximumPayload(JobProcessChannel.TERMINAL, IpcFrame.PAGE);
            byte[] firstLarge = maximumPayload(JobProcessChannel.TERMINAL, IpcFrame.PAGE + 1);
            commands.handOffTerminal(new byte[128]);
            commands.handOffTerminal(lastSmall);
            commands.handOffTerminal(firstLarge);
            commands.handOffTerminal(new byte[65536]);
            commands.handOffTerminal(new byte[JobProcessChannel.MAX_ORDINARY_BYTES]);
            assertThrows(
                    TerminalMetricsTooLarge.class,
                    () -> commands.handOffTerminal(new byte[JobProcessChannel.MAX_FRAME]));
            commands.handOffTerminal(new byte[256]);
            assertEquals(
                    List.of(
                            "terminal/128",
                            "terminal/" + lastSmall.length,
                            "terminal/" + firstLarge.length,
                            "terminal/65536",
                            "terminal/33554432",
                            "terminal/256"),
                    deliveries);
        }
    }

    @Test
    @Timeout(25)
    void terminalAndSmallRequestsProgressWithoutDrainingOrdinaryTraffic() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedInputStream replies = new PipedInputStream(128 * 1024);
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, requests, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, replies, upload, e -> {})) {
            CountDownLatch entered = new CountDownLatch(1);
            worker.start(
                    (command, data) -> {
                        if ("hold".equals(command)) {
                            entered.countDown();
                            release.await(15, TimeUnit.SECONDS);
                        }
                        return null;
                    });
            child.start((command, data) -> null);
            var held = child.request("hold", new byte[2 * 1024 * 1024]);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var commands = new TaskIpc(child);
            var delivery =
                    java.util.concurrent.CompletableFuture.runAsync(
                            () ->
                                    commands.handOffTerminal(
                                            new byte
                                                    [JobProcessChannel.MAX_ORDINARY_BYTES
                                                            - 1024 * 1024]));
            try {
                child.request("invoke").get(2, TimeUnit.SECONDS);
                delivery.get(6, TimeUnit.SECONDS);
                assertFalse(held.isDone());
                child.request("status").get(2, TimeUnit.SECONDS);
                child.request("lease").get(2, TimeUnit.SECONDS);
                child.request("cancel").get(2, TimeUnit.SECONDS);
            } finally {
                release.countDown();
            }
            held.get(5, TimeUnit.SECONDS);
            delivery.get(10, TimeUnit.SECONDS);
            child.request("invoke").get(2, TimeUnit.SECONDS);
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(20)
    void leaseAndFailureProgressBeforeTheLargeRequestIsComplete() throws Exception {
        // Park the pipe in its first page until the control frames are queued.
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CountDownLatch controlsDelivered = new CountDownLatch(2);
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedInputStream replies = new PipedInputStream(128 * 1024);
                PipedOutputStream upload =
                        new PipedOutputStream(requests) {
                            private int written;

                            @Override
                            public void write(byte[] b, int off, int len) throws IOException {
                                written += len;
                                if (written >= 4096 && resume.getCount() > 0) {
                                    started.countDown();
                                    try {
                                        if (!resume.await(5, TimeUnit.SECONDS)) {
                                            throw new IOException("Waiting for control requests");
                                        }
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        throw new IOException(e);
                                    }
                                }
                                if (written > 1024 * 1024 && controlsDelivered.getCount() != 0) {
                                    try {
                                        if (!controlsDelivered.await(3, TimeUnit.SECONDS)) {
                                            throw new IOException(
                                                    "Large frame starved control traffic");
                                        }
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        throw new IOException(e);
                                    }
                                }
                                super.write(b, off, len);
                            }
                        };
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, requests, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, replies, upload, e -> {})) {
            // Examine the wire order. Handler execution order alone is not a transport guarantee.
            var observed = new CopyOnWriteArrayList<String>();
            worker.start(
                    (command, data) -> {
                        observed.add(command);
                        if (!"invoke".equals(command)) {
                            controlsDelivered.countDown();
                        }
                        return null;
                    });
            child.start((command, data) -> null);
            var large = child.request("invoke", new byte[8 * 1024 * 1024]);
            assertTrue(started.await(4, TimeUnit.SECONDS));
            var lease = child.request("lease");
            var failure = child.request("status");
            resume.countDown();
            lease.get(4, TimeUnit.SECONDS);
            failure.get(4, TimeUnit.SECONDS);
            large.get(8, TimeUnit.SECONDS);
            assertEquals(3, observed.size());
            assertEquals("invoke", observed.get(2));
        } finally {
            resume.countDown();
        }
    }

    /**
     * Both pipes take at least eight seconds per max-size message, longer than a write grant.
     * Cancellation and early failure must progress inside the same pages as lease renewals.
     */
    @Test
    @Timeout(45)
    void renewalMakesProgressInsideBothLargeFrames(org.junit.jupiter.api.TestReporter reporter)
            throws Exception {
        CountDownLatch started = new CountDownLatch(2);
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedInputStream replies = new PipedInputStream(128 * 1024);
                PipedOutputStream upload = pacedPipe(requests, started);
                PipedOutputStream download = pacedPipe(replies, started);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, requests, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, replies, upload, e -> {})) {
            worker.start((command, data) -> "lease".equals(command) || "status".equals(command));
            child.start((command, data) -> "lease".equals(command) || "cancel".equals(command));
            var terminal =
                    child.request(
                            JobProcessChannel.TERMINAL, maximumPayload(JobProcessChannel.TERMINAL));
            var checkpoint =
                    worker.request(
                            JobProcessChannel.CHECKPOINT_CALLBACK,
                            maximumPayload(JobProcessChannel.CHECKPOINT_CALLBACK));
            assertTrue(started.await(10, TimeUnit.SECONDS));
            int renewals = 0;
            long longest = 0;
            while (!terminal.isDone() && !checkpoint.isDone()) {
                long sent = System.nanoTime();
                var up = child.<Boolean>request("lease");
                var down = worker.<Boolean>request("lease");
                var cancel = worker.<Boolean>request("cancel");
                var failing = child.<Boolean>request("status");
                assertTrue(up.get(5, TimeUnit.SECONDS));
                assertTrue(down.get(5, TimeUnit.SECONDS));
                assertTrue(cancel.get(5, TimeUnit.SECONDS));
                assertTrue(failing.get(5, TimeUnit.SECONDS));
                longest = Math.max(longest, System.nanoTime() - sent);
                assertTrue(longest < TimeUnit.SECONDS.toNanos(5));
                renewals++;
                TimeUnit.MILLISECONDS.sleep(500);
            }
            terminal.get(10, TimeUnit.SECONDS);
            checkpoint.get(10, TimeUnit.SECONDS);
            reporter.publishEntry("renewal count", Integer.toString(renewals));
            reporter.publishEntry(
                    "longest round trip ms", Long.toString(TimeUnit.NANOSECONDS.toMillis(longest)));
            assertTrue(renewals >= 2);
            assertFalse(child.underPressure());
            assertFalse(worker.underPressure());
        }
    }

    private byte[] maximumPayload(String command) throws IOException {
        return maximumPayload(command, JobProcessChannel.MAX_FRAME);
    }

    private byte[] maximumPayload(String command, int limit) throws IOException {
        try (var out = serializer.createObjectDataOutput()) {
            out.writeLong(1);
            out.writeString(command);
            out.writeObject(new byte[0]);
            return new byte[limit - out.toByteArray().length];
        }
    }

    private static PipedOutputStream pacedPipe(PipedInputStream input, CountDownLatch started)
            throws IOException {
        return new PipedOutputStream(input) {
            private boolean active;

            @Override
            public void write(byte[] bytes, int offset, int length) throws IOException {
                if (!active && length >= 512) {
                    started.countDown();
                    active = true;
                }
                if (length >= 512) {
                    java.util.concurrent.locks.LockSupport.parkNanos(
                            TimeUnit.SECONDS.toNanos(1) * length / (8L * 1024 * 1024));
                }
                super.write(bytes, offset, length);
            }
        };
    }

    /**
     * A full terminal may take longer than the RPC timeout to transfer. Hold both acknowledgements
     * for ten seconds while a sibling sends an early failure notification and renews its lease.
     */
    @Test
    @Timeout(45)
    void largeTerminalSurvivesSustainedOrdinaryPressure() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedInputStream replies = new PipedInputStream(128 * 1024);
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, requests, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, () -> replies, upload, e -> {}, 3000)) {
            // Until the peer starts reading no request can return physical credit.
            for (int i = 0; i < JobProcessChannel.MAX_ORDINARY_PENDING; i++) {
                assertFalse(child.request("invoke").isCompletedExceptionally());
            }
            var deliveries = new CopyOnWriteArrayList<Integer>();
            var commands = new TaskIpc(child);
            byte[] payload = maximumPayload(JobProcessChannel.TERMINAL);
            var delivery = CompletableFuture.runAsync(() -> commands.handOffTerminal(payload));
            // The small ordinary headers cannot fill a page. Wait for the terminal to start
            // before allowing the peer to release even one ordinary slot.
            await().atMost(10, TimeUnit.SECONDS).until(() -> requests.available() >= IpcFrame.PAGE);
            worker.start(
                    (command, data) -> {
                        if (JobProcessChannel.TERMINAL.equals(command)) {
                            deliveries.add(data.<byte[]>readObject().length);
                            received.countDown();
                            assertTrue(release.await(20, TimeUnit.SECONDS));
                        }
                        return null;
                    });
            child.start((command, data) -> null);
            assertTrue(received.await(15, TimeUnit.SECONDS));
            commands.sendControl("status").get(3, TimeUnit.SECONDS);
            child.request("lease").get(3, TimeUnit.SECONDS);
            assertThrows(TimeoutException.class, () -> delivery.get(10, TimeUnit.SECONDS));
            release.countDown();
            delivery.get(10, TimeUnit.SECONDS);
            assertEquals(List.of(payload.length), deliveries);
            child.request("lease").get(3, TimeUnit.SECONDS);
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(30)
    void smallTerminalUsesOnlyItsOwnReservationWhenAllOrdinaryCallsAreBusy() throws Exception {
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedInputStream replies = new PipedInputStream(128 * 1024);
                PipedOutputStream upload = new PipedOutputStream(requests);
                JobProcessChannel child =
                        new JobProcessChannel(serializer, replies, upload, e -> {})) {
            for (int i = 0; i < JobProcessChannel.MAX_ORDINARY_PENDING; i++) {
                assertFalse(child.request("invoke").isCompletedExceptionally());
            }
            assertFalse(
                    child.request(JobProcessChannel.TERMINAL, new byte[1024])
                            .isCompletedExceptionally());
            assertFalse(child.request("status").isCompletedExceptionally());
            assertTrue(child.request(JobProcessChannel.TERMINAL).isCompletedExceptionally());
            assertFalse(child.request("cancel").isCompletedExceptionally());
            assertFalse(child.request("lease").isCompletedExceptionally());
        }
    }

    @Test
    void terminalSlotRequiresBothCreditsAndResponse() throws Exception {
        var pending = new PendingRequests();
        var terminal = PendingRequests.TrafficClass.TERMINAL;
        var returned = new java.util.concurrent.atomic.AtomicInteger();
        for (boolean creditFirst : List.of(false, true)) {
            var request = pending.admit("terminal", terminal);
            assertTrue(pending.commit(request, 65537, returned::incrementAndGet));
            if (creditFirst) {
                pending.returnCredit(request.id, request.command, 65537);
            } else {
                assertEquals(request, pending.claim(request.id));
                pending.delivered(request);
            }
            assertTrue(pending.admit("terminal", terminal) == null);
            if (creditFirst) {
                assertEquals(request, pending.claim(request.id));
                pending.delivered(request);
            } else {
                pending.returnCredit(request.id, request.command, 65537);
            }
            pending.returnCredit(request.id, request.command, 65537);
        }
        assertEquals(2, returned.get());
    }

    /**
     * The two acknowledgements may cross on the pipe. Only their combination admits the next
     * terminal. A repeated signal may never complete it or release its buffer.
     */
    @Test
    @Timeout(15)
    void delayedCreditDoesNotResendOrBlockTheNextTerminalForever() throws Exception {
        try (var requests = new PipedInputStream(4096);
                var upload = new PipedOutputStream(requests);
                var replies = new PipedInputStream(4096);
                var peer = new DataOutputStream(new PipedOutputStream(replies));
                var input = new DataInputStream(requests);
                var child = new JobProcessChannel(serializer, replies, upload, ignored -> {})) {
            child.start((command, data) -> null);
            var commands = new TaskIpc(child);
            var first = CompletableFuture.runAsync(() -> commands.handOffTerminal(1));
            int length = input.readInt();
            long id = readRequest(input, length, JobProcessChannel.TERMINAL, 1);
            signal(peer, id, "response", length);
            first.get(3, TimeUnit.SECONDS);
            var second = CompletableFuture.runAsync(() -> commands.handOffTerminal(2));
            assertThrows(TimeoutException.class, () -> second.get(100, TimeUnit.MILLISECONDS));
            assertEquals(0, input.available());
            signal(peer, id, "credit-return", length);
            int nextLength = input.readInt();
            long next = readRequest(input, nextLength, JobProcessChannel.TERMINAL, 2);
            assertTrue(next > id);
            signal(peer, id, "response", length);
            signal(peer, id, "credit-return", length);
            signal(peer, next, "credit-return", nextLength);
            assertThrows(TimeoutException.class, () -> second.get(100, TimeUnit.MILLISECONDS));
            signal(peer, next, "response", nextLength);
            second.get(3, TimeUnit.SECONDS);
            assertEquals(0, input.available());
        }
    }

    /**
     * Drop either half of a terminal exchange, or reject the reserved handler outright. No second
     * terminal may be written, even if the business reply already reached the caller.
     */
    @Test
    @Timeout(20)
    void missingTerminalSignalOrUnexpectedBusyDisconnectsThePipe() throws Exception {
        for (String onlySignal : List.of("response", "credit-return", "busy")) {
            var disconnected = new CompletableFuture<Throwable>();
            try (var requests = new PipedInputStream(4096);
                    var upload = new PipedOutputStream(requests);
                    var replies = new PipedInputStream(4096);
                    var peer = new DataOutputStream(new PipedOutputStream(replies));
                    var input = new DataInputStream(requests);
                    var child =
                            new JobProcessChannel(
                                    serializer,
                                    () -> replies,
                                    upload,
                                    disconnected::complete,
                                    100,
                                    1000)) {
                child.start((command, data) -> null);
                var commands = new TaskIpc(child);
                var sent = CompletableFuture.runAsync(() -> commands.handOffTerminal(1));
                int length = input.readInt();
                long id = readRequest(input, length, JobProcessChannel.TERMINAL, 1);
                signal(peer, id, onlySignal, length);
                Throwable failure = disconnected.get(5, TimeUnit.SECONDS);
                if ("busy".equals(onlySignal)) {
                    assertTrue(failure instanceof IOException);
                    assertTrue(failure.getMessage().contains("rejected reserved terminal"));
                } else {
                    assertTrue(failure instanceof TimeoutException);
                }
                if ("response".equals(onlySignal)) {
                    sent.get(3, TimeUnit.SECONDS);
                } else {
                    assertThrows(ExecutionException.class, () -> sent.get(3, TimeUnit.SECONDS));
                }
                assertEquals(0, input.available());
            }
        }
    }

    private long readRequest(DataInputStream input, int length, String command, int expected)
            throws IOException {
        var frame = serializer.createObjectDataInput(input.readNBytes(length));
        long id = frame.readLong();
        assertEquals(command, frame.readString());
        assertEquals(expected, frame.<Integer>readObject().intValue());
        return id;
    }

    /**
     * Act as the peer so each physical credit and business receipt can be delayed independently.
     */
    private void signal(DataOutputStream peer, long id, String command, int length)
            throws IOException {
        signal(peer, id, command, length, JobProcessChannel.TERMINAL);
    }

    private void signal(DataOutputStream peer, long id, String command, int length, String request)
            throws IOException {
        try (var frame = serializer.createObjectDataOutput()) {
            frame.writeLong(id);
            frame.writeString(command);
            if ("credit-return".equals(command)) {
                frame.writeBoolean(false);
                frame.writeInt(length);
                frame.writeString(request);
            } else {
                frame.writeObject(null);
            }
            byte[] bytes = frame.toByteArray();
            peer.writeInt(bytes.length);
            peer.write(bytes);
            peer.flush();
        }
    }

    /**
     * Withhold the credit for a large reply. The terminal deadline includes time spent waiting for
     * that same window, even though the pipe has not seen the terminal header yet.
     */
    @Test
    @Timeout(15)
    void stalledReplyWindowCannotTrapTheTerminalEncoder() throws Exception {
        var disconnected = new CompletableFuture<Throwable>();
        try (var requests = new PipedInputStream(4096);
                var upload = new PipedOutputStream(requests);
                var replies = new PipedInputStream(4096);
                var peer = new DataOutputStream(new PipedOutputStream(replies));
                var input = new DataInputStream(requests);
                var child =
                        new JobProcessChannel(
                                serializer,
                                () -> replies,
                                upload,
                                disconnected::complete,
                                100,
                                1000)) {
            child.start((command, data) -> new byte[1024]);
            signal(peer, 1, "invoke", 0);
            List<String> observed = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                var frame = serializer.createObjectDataInput(input.readNBytes(input.readInt()));
                assertEquals(1L, frame.readLong());
                observed.add(frame.readString());
            }
            assertTrue(observed.contains("response"));
            assertTrue(observed.contains("credit-return"));
            var commands = new TaskIpc(child);
            var attempted =
                    CompletableFuture.runAsync(
                            () -> commands.handOffTerminal(new byte[IpcFrame.PAGE]));
            assertTrue(disconnected.get(5, TimeUnit.SECONDS) instanceof TimeoutException);
            assertThrows(ExecutionException.class, () -> attempted.get(3, TimeUnit.SECONDS));
            assertEquals(0, input.available());
        }
    }

    @Test
    @Timeout(30)
    void independentReservationsSurviveControlBursts() throws Exception {
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedInputStream replies = new PipedInputStream(128 * 1024);
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, requests, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, replies, upload, e -> {})) {
            for (String command : List.of("cancel", "status", "lease")) {
                int slots = command.equals("lease") ? 4 : command.equals("status") ? 1 : 2;
                for (int i = 0; i < slots; i++) {
                    assertFalse(child.request(command, new byte[1024]).isCompletedExceptionally());
                }
                assertTrue(child.request(command).isCompletedExceptionally(), command);
            }
            for (int i = 0; i < JobProcessChannel.MAX_ORDINARY_PENDING; i++) {
                assertFalse(child.request("invoke").isCompletedExceptionally());
            }
            for (int i = 0; i < JobProcessChannel.RESERVED_CHECKPOINT_PENDING; i++) {
                assertFalse(
                        child.request(JobProcessChannel.CHECKPOINT_MASTER)
                                .isCompletedExceptionally());
            }
        }
    }

    /**
     * Hold both large-reply windows in the decoders. The waiting encoders still own their incoming
     * request bytes, yet tiny nested calls and lease renewals must continue to work.
     */
    @Test
    @Timeout(30)
    void creditForALargeReplyReturnsAfterDecodingNotPipeFlush() throws Exception {
        CountDownLatch secondHandled = new CountDownLatch(2);
        SlowReply.decoding = new CountDownLatch(2);
        SlowReply.resume = new CountDownLatch(1);
        try (PipedInputStream requests = new PipedInputStream(128 * 1024);
                PipedInputStream replies = new PipedInputStream(128 * 1024);
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, requests, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, replies, upload, e -> {})) {
            child.negotiate(4 * 1024 * 1024);
            worker.negotiate(4 * 1024 * 1024);
            JobProcessChannel.Handler handler =
                    (command, data) -> {
                        if ("first".equals(command)) {
                            return new SlowReply();
                        }
                        if ("second".equals(command)) {
                            secondHandled.countDown();
                            return new byte[1024 * 1024];
                        }
                        if ("inner".equals(command)) {
                            return true;
                        }
                        return new byte[1024];
                    };
            child.start(handler);
            worker.start(
                    (command, data) ->
                            "outer".equals(command)
                                    ? worker.request("inner").join()
                                    : handler.handle(command, data));
            var first = child.request("first");
            var reverseFirst = worker.request("first");
            CompletableFuture<byte[]> second;
            CompletableFuture<byte[]> reverseSecond;
            try {
                assertTrue(SlowReply.decoding.await(5, TimeUnit.SECONDS));
                // Each direction can spend 2 MiB on ordinary requests in the negotiated budget.
                byte[] held = new byte[1536 * 1024];
                second = child.request("second", held);
                reverseSecond = worker.request("second", held);
                assertTrue(secondHandled.await(5, TimeUnit.SECONDS));
                assertEquals(1024, child.<byte[]>request("lease").get(3, TimeUnit.SECONDS).length);
                assertTrue(child.<Boolean>request("outer").get(3, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> second.get(500, TimeUnit.MILLISECONDS));
                assertFalse(reverseSecond.isDone());
                assertTrue(child.underPressure());
                assertTrue(worker.underPressure());
                assertTrue(child.request("invoke", held).isCompletedExceptionally());
                assertTrue(worker.request("invoke", held).isCompletedExceptionally());
            } finally {
                SlowReply.resume.countDown();
            }
            assertTrue(first.get(5, TimeUnit.SECONDS) instanceof SlowReply);
            assertTrue(reverseFirst.get(5, TimeUnit.SECONDS) instanceof SlowReply);
            assertEquals(1024 * 1024, second.get(5, TimeUnit.SECONDS).length);
            assertEquals(1024 * 1024, reverseSecond.get(5, TimeUnit.SECONDS).length);
            await().atMost(3, TimeUnit.SECONDS)
                    .until(() -> !worker.underPressure() && !child.underPressure());
        }
    }

    @Test
    void jobProcessFrameStopsBeforeExceedingItsRemainingByteBudget() {
        IpcFrame frame = new IpcFrame(9, bytes -> true);
        frame.write(0);
        frame.write(new byte[8], 0, 8);
        assertThrows(IllegalStateException.class, () -> frame.write(0));
        assertThrows(IllegalStateException.class, () -> frame.write(new byte[20], 0, 20));
        assertEquals(9, frame.size());
    }

    @Test
    @Timeout(30)
    void ordinaryTimeoutRetainsPhysicalCapacityUntilLateReply() throws Exception {
        CountDownLatch invoked = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        AtomicBoolean disconnected = new AtomicBoolean();
        try (PipedInputStream requests = new PipedInputStream(1024 * 1024);
                PipedInputStream replies = new PipedInputStream();
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(
                                serializer, requests, download, e -> disconnected.set(true));
                JobProcessChannel child =
                        new JobProcessChannel(
                                serializer,
                                () -> replies,
                                upload,
                                e -> disconnected.set(true),
                                1500)) {
            child.start((command, data) -> true);
            worker.start(
                    (command, data) -> {
                        if ("invoke".equals(command)) {
                            data.readObject();
                            invoked.countDown();
                            finish.await(15, TimeUnit.SECONDS);
                        }
                        return true;
                    });
            try {
                var reply = child.request("invoke", new byte[25 * 1024 * 1024]);
                assertTrue(invoked.await(5, TimeUnit.SECONDS));
                assertTrue(
                        assertThrows(ExecutionException.class, () -> reply.get(5, TimeUnit.SECONDS))
                                        .getCause()
                                instanceof java.util.concurrent.TimeoutException);
                assertTrue(child.underPressure());
                assertEquals(Boolean.TRUE, child.request("lease").get(2, TimeUnit.SECONDS));
                assertFalse(disconnected.get());
            } finally {
                finish.countDown();
            }
            org.awaitility.Awaitility.await()
                    .atMost(5, TimeUnit.SECONDS)
                    .until(() -> !child.underPressure());
            assertEquals(Boolean.TRUE, child.request("member").get(3, TimeUnit.SECONDS));
            assertFalse(disconnected.get());
        }
    }

    @Test
    @Timeout(30)
    void blockedReplyContinuationCannotStarveALease() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (PipedInputStream requests = new PipedInputStream();
                PipedInputStream replies = new PipedInputStream();
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, requests, download, ignored -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, replies, upload, ignored -> {})) {
            CompletableFuture<Integer> response = child.request("invoke", 42);
            var callback =
                    response.thenAccept(
                            value -> {
                                entered.countDown();
                                try {
                                    release.await(15, TimeUnit.SECONDS);
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                }
                            });
            child.start((command, data) -> data.readObject());
            worker.start((command, data) -> data.readObject());
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertEquals("alive", child.request("lease", "alive").get(3, TimeUnit.SECONDS));
            } finally {
                release.countDown();
            }
            callback.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @Timeout(30)
    void checkpointIpcMakesProgressWhenOrdinaryChannelBudgetIsSaturated() throws Exception {
        CountDownLatch releaseOrdinary = new CountDownLatch(1);
        AtomicBoolean disconnected = new AtomicBoolean(false);
        try (PipedInputStream toWorker = new PipedInputStream(1024 * 1024);
                PipedOutputStream fromChild = new PipedOutputStream(toWorker);
                PipedInputStream toChild = new PipedInputStream(1024 * 1024);
                PipedOutputStream fromWorker = new PipedOutputStream(toChild);
                JobProcessChannel worker =
                        new JobProcessChannel(
                                serializer, toWorker, fromWorker, e -> disconnected.set(true));
                JobProcessChannel child =
                        new JobProcessChannel(
                                serializer, toChild, fromChild, e -> disconnected.set(true))) {
            // Saturate worker->child ordinary pending capacity before the child drains frames.
            List<CompletableFuture<Integer>> ordinary = new ArrayList<>();
            for (int i = 0; i < JobProcessChannel.MAX_ORDINARY_PENDING; i++) {
                ordinary.add(worker.request("invoke", i));
            }
            // The next ordinary request must be rejected while checkpoint and control stay open.
            CompletableFuture<Integer> rejectedOrdinary = worker.request("invoke", 9999);
            assertTrue(rejectedOrdinary.isCompletedExceptionally());
            Throwable overload =
                    assertThrows(
                                    java.util.concurrent.ExecutionException.class,
                                    () -> rejectedOrdinary.get(5, TimeUnit.SECONDS))
                            .getCause();
            assertTrue(overload instanceof IOException);

            // Even with ordinary capacity 100% full, all reserved checkpoint callbacks and control
            // commands must be admitted into pending.
            List<CompletableFuture<Integer>> checkpoints = new ArrayList<>();
            for (int i = 0; i < JobProcessChannel.RESERVED_CHECKPOINT_PENDING; i++) {
                checkpoints.add(worker.request(JobProcessChannel.CHECKPOINT_CALLBACK, i));
            }
            List<CompletableFuture<Integer>> control = new ArrayList<>();
            for (String command :
                    List.of(
                            "cancel",
                            "cancel",
                            "status",
                            JobProcessChannel.TERMINAL,
                            "lease",
                            "lease",
                            "lease",
                            "lease")) {
                control.add(worker.request(command, control.size()));
            }

            // Start both endpoints with ordinary "invoke" blocked on the child handler pool.
            worker.start((command, data) -> data.readObject());
            child.start(
                    (command, data) -> {
                        int value = data.readObject();
                        if ("invoke".equals(command)) {
                            releaseOrdinary.await(15, TimeUnit.SECONDS);
                        }
                        return value;
                    });

            // All reserved checkpoint callbacks and control commands complete while ordinary
            // handlers remain saturated.
            for (int i = 0; i < checkpoints.size(); i++) {
                assertEquals(i, checkpoints.get(i).get(10, TimeUnit.SECONDS));
            }
            for (int i = 0; i < control.size(); i++) {
                assertEquals(i, control.get(i).get(10, TimeUnit.SECONDS));
            }
            assertFalse(disconnected.get());
        } finally {
            releaseOrdinary.countDown();
        }

        // Verify the reverse direction (child->worker): checkpoint master acknowledgements stay
        // admitted and complete even while ordinary "member" requests saturate the child channel.
        CountDownLatch releaseMember = new CountDownLatch(1);
        AtomicBoolean reverseDisconnected = new AtomicBoolean(false);
        try (PipedInputStream toWorker = new PipedInputStream(1024 * 1024);
                PipedOutputStream fromChild = new PipedOutputStream(toWorker);
                PipedInputStream toChild = new PipedInputStream(1024 * 1024);
                PipedOutputStream fromWorker = new PipedOutputStream(toChild);
                JobProcessChannel worker =
                        new JobProcessChannel(
                                serializer,
                                toWorker,
                                fromWorker,
                                e -> reverseDisconnected.set(true));
                JobProcessChannel child =
                        new JobProcessChannel(
                                serializer,
                                toChild,
                                fromChild,
                                e -> reverseDisconnected.set(true))) {
            List<CompletableFuture<Integer>> ordinary = new ArrayList<>();
            for (int i = 0; i < JobProcessChannel.MAX_ORDINARY_PENDING; i++) {
                ordinary.add(child.request("member", i));
            }
            CompletableFuture<Integer> rejectedMember = child.request("member", 9999);
            assertTrue(rejectedMember.isCompletedExceptionally());

            List<CompletableFuture<Integer>> masterAcks = new ArrayList<>();
            for (int i = 0; i < JobProcessChannel.RESERVED_CHECKPOINT_PENDING; i++) {
                masterAcks.add(child.request(JobProcessChannel.CHECKPOINT_MASTER, i));
            }
            child.start((command, data) -> data.readObject());
            worker.start(
                    (command, data) -> {
                        int value = data.readObject();
                        if ("member".equals(command)) {
                            releaseMember.await(15, TimeUnit.SECONDS);
                        }
                        return value;
                    });
            for (int i = 0; i < masterAcks.size(); i++) {
                assertEquals(i, masterAcks.get(i).get(10, TimeUnit.SECONDS));
            }
            assertFalse(reverseDisconnected.get());
        } finally {
            releaseMember.countDown();
        }
    }

    @Test
    @Timeout(30)
    void inFlightSerializationChargesBytesAndReturnsThemOnFailure() throws Exception {
        CountDownLatch encoding = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DataSerializable blocker =
                new DataSerializable() {
                    @Override
                    public void writeData(ObjectDataOutput out) throws IOException {
                        encoding.countDown();
                        try {
                            release.await(15, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        throw new IOException("injected serialization failure");
                    }

                    @Override
                    public void readData(ObjectDataInput in) {
                        throw new AssertionError("Partial frame was delivered");
                    }
                };
        var pool = Executors.newSingleThreadExecutor();
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream output = new PipedOutputStream(input);
                JobProcessChannel channel =
                        new JobProcessChannel(serializer, input, output, ignored -> {})) {
            // Hold a frame in the encoder before enqueueing it. A second request cannot
            // spend the same bytes, even though the writer queue is completely empty.
            Future<CompletableFuture<Object>> first =
                    pool.submit(
                            () -> channel.request("member", new byte[25 * 1024 * 1024], blocker));
            try {
                assertTrue(encoding.await(10, TimeUnit.SECONDS));
                assertTrue(channel.underPressure());
                assertTrue(
                        channel.request("member", new byte[8 * 1024 * 1024])
                                .isCompletedExceptionally());
                assertEquals(0, input.available());
            } finally {
                release.countDown();
            }
            assertTrue(first.get(5, TimeUnit.SECONDS).isCompletedExceptionally());
            assertFalse(channel.underPressure());
            // Even after growing into the shared window a partial terminal must remain off
            // the wire. A serializer failure may only lead to the small handoff error path.
            var commands = new TaskIpc(channel);
            assertThrows(
                    TaskIpc.TerminalEncodingException.class,
                    () -> commands.handOffTerminal(new byte[IpcFrame.PAGE], blocker));
            assertEquals(0, input.available());
            assertFalse(
                    channel.request("member", new byte[8 * 1024 * 1024])
                            .isCompletedExceptionally());
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    /** A flushed checkpoint still occupies the peer's buffer until its master RPC finishes. */
    @Test
    void disconnectFailureStillCompletesEveryInflightRequest() throws Exception {
        try (PipedInputStream requests = new PipedInputStream();
                PipedInputStream replies = new PipedInputStream();
                PipedOutputStream output = new PipedOutputStream(requests);
                JobProcessChannel channel =
                        new JobProcessChannel(
                                serializer,
                                replies,
                                output,
                                failure -> {
                                    throw new IllegalStateException("termination failed");
                                })) {
            CompletableFuture<Boolean> first = channel.request("first");
            CompletableFuture<Boolean> second = channel.request("second");
            assertThrows(IllegalStateException.class, channel::close);
            assertTrue(first.isCompletedExceptionally());
            assertTrue(second.isCompletedExceptionally());
        }
    }

    @Test
    @Timeout(30)
    void slowCheckpointHandlerRetainsBytesButDoesNotDisconnectLease() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean disconnected = new AtomicBoolean();
        try (PipedInputStream requests = new PipedInputStream(256 * 1024);
                PipedInputStream replies = new PipedInputStream();
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(
                                serializer, requests, download, e -> disconnected.set(true));
                JobProcessChannel child =
                        new JobProcessChannel(
                                serializer, replies, upload, e -> disconnected.set(true))) {
            worker.start(
                    (command, data) -> {
                        if (JobProcessChannel.CHECKPOINT_MASTER.equals(command)) {
                            received.countDown();
                            return release.await(20, TimeUnit.SECONDS);
                        }
                        return true;
                    });
            child.start((command, data) -> null);
            byte[] state = new byte[JobProcessChannel.MAX_CHECKPOINT_BYTES / 2 + 1];
            CompletableFuture<Boolean> first =
                    child.request(JobProcessChannel.CHECKPOINT_MASTER, state);
            assertTrue(received.await(5, TimeUnit.SECONDS));
            CompletableFuture<Boolean> second =
                    child.request(JobProcessChannel.CHECKPOINT_MASTER, state);
            assertTrue(
                    assertThrows(ExecutionException.class, () -> second.get(5, TimeUnit.SECONDS))
                                    .getCause()
                            instanceof IOException);
            assertEquals(Boolean.TRUE, child.request("lease").get(5, TimeUnit.SECONDS));
            release.countDown();
            assertTrue(first.get(5, TimeUnit.SECONDS));
            assertEquals(
                    Boolean.TRUE,
                    child.request(JobProcessChannel.CHECKPOINT_MASTER, state)
                            .get(5, TimeUnit.SECONDS));
            assertFalse(disconnected.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(30)
    void largeCheckpointLeaseAndRepliesProgressWhenOrdinaryBytesAreSaturated() throws Exception {
        CountDownLatch releaseOrdinary = new CountDownLatch(1);
        CountDownLatch replyQueued = new CountDownLatch(1);
        AtomicBoolean disconnected = new AtomicBoolean(false);
        // Keep the child->worker pipe smaller than one 4 MiB ordinary frame so frames stay queued
        // in the child's writer and exhaust the ordinary outbound byte pool before worker starts.
        try (PipedInputStream toWorker = new PipedInputStream(256 * 1024);
                PipedOutputStream fromChild = new PipedOutputStream(toWorker);
                PipedInputStream toChild = new PipedInputStream(65536);
                PipedOutputStream fromWorker = new PipedOutputStream(toChild);
                JobProcessChannel worker =
                        new JobProcessChannel(
                                serializer, toWorker, fromWorker, e -> disconnected.set(true));
                JobProcessChannel child =
                        new JobProcessChannel(
                                serializer, toChild, fromChild, e -> disconnected.set(true))) {
            child.start(
                    (command, data) -> {
                        if ("ping".equals(command)) {
                            replyQueued.countDown();
                            return "pong";
                        }
                        return null;
                    });

            // Fill ordinary outbound bytes (~31.5 MiB) so ordinary byte headroom is exhausted.
            byte[] ordinaryChunk = new byte[4 * 1024 * 1024 - 64 * 1024];
            List<CompletableFuture<Integer>> ordinary = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                ordinary.add(child.request("member", ordinaryChunk));
            }
            CompletableFuture<Integer> saturatedOrdinary =
                    child.request("member", new byte[1024 * 1024]);
            assertTrue(saturatedOrdinary.isCompletedExceptionally());
            assertTrue(
                    assertThrows(
                                            java.util.concurrent.ExecutionException.class,
                                            () -> saturatedOrdinary.get(5, TimeUnit.SECONDS))
                                    .getCause()
                            instanceof IOException);
            assertFalse(disconnected.get());

            // An oversized individual request must fail explicitly without closing the channel.
            CompletableFuture<Integer> oversizedOrdinary =
                    child.request("member", new byte[JobProcessChannel.MAX_ORDINARY_BYTES + 1024]);
            assertTrue(oversizedOrdinary.isCompletedExceptionally());
            assertFalse(disconnected.get());

            // While ordinary writes hold ~31.5 MiB (leaving <1 MiB of ordinary budget), enqueue a
            // valid >1 MiB (2 MiB) checkpoint acknowledgement, a lease renewal, and a peer reply.
            byte[] checkpointState = new byte[2 * 1024 * 1024];
            checkpointState[0] = 42;
            checkpointState[checkpointState.length - 1] = 99;
            CompletableFuture<Integer> checkpointAck =
                    child.request(JobProcessChannel.CHECKPOINT_MASTER, checkpointState);
            CompletableFuture<Boolean> leaseRenew = child.request("lease");
            CompletableFuture<String> peerReply = worker.request("ping");
            assertTrue(replyQueued.await(5, TimeUnit.SECONDS));
            assertFalse(checkpointAck.isCompletedExceptionally());
            assertFalse(leaseRenew.isCompletedExceptionally());
            assertFalse(disconnected.get());

            // Start the worker with ordinary "member" blocked while checkpoint and lease run.
            worker.start(
                    (command, data) -> {
                        if ("member".equals(command)) {
                            Object request = data.readObject();
                            if (request instanceof RestoredSplitOperation
                                    || request instanceof AssignSplitOperation) {
                                return request.getClass().getSimpleName();
                            }
                            releaseOrdinary.await(15, TimeUnit.SECONDS);
                            return ((byte[]) request).length;
                        }
                        if (JobProcessChannel.CHECKPOINT_MASTER.equals(command)) {
                            byte[] state = data.readObject();
                            assertEquals(42, state[0]);
                            assertEquals(99, state[state.length - 1]);
                            return state.length;
                        }
                        if ("lease".equals(command)) {
                            return Boolean.TRUE;
                        }
                        return null;
                    });

            assertEquals(checkpointState.length, checkpointAck.get(15, TimeUnit.SECONDS));
            assertEquals(Boolean.TRUE, leaseRenew.get(15, TimeUnit.SECONDS));
            assertEquals("pong", peerReply.get(15, TimeUnit.SECONDS));
            // The ordinary pool still has less than 1 MiB. Both 2 MiB split transfers must
            // use the state pool without changing the member command.
            TaskLocation reader = new TaskLocation(new TaskGroupLocation(1L, 1, 2L), 1L, 0);
            for (Object op :
                    List.of(
                            new RestoredSplitOperation(reader, List.of(checkpointState), 0),
                            new AssignSplitOperation<>(reader, List.of(checkpointState)))) {
                assertEquals(
                        op.getClass().getSimpleName(),
                        child.request("member", op).get(5, TimeUnit.SECONDS));
            }
            // The lease passed all eight frames in the pipe, but their handlers still own the
            // bytes. Cancelling a caller's future must not free remote capacity either.
            assertTrue(ordinary.remove(0).cancel(false));
            assertTrue(child.request("member", new byte[1024 * 1024]).isCompletedExceptionally());
            assertFalse(disconnected.get());
            assertEquals(Boolean.TRUE, child.request("lease").get(5, TimeUnit.SECONDS));
            releaseOrdinary.countDown();
            for (CompletableFuture<Integer> req : ordinary) {
                assertEquals(ordinaryChunk.length, req.get(15, TimeUnit.SECONDS));
            }
            assertEquals(
                    ordinaryChunk.length,
                    child.request("member", ordinaryChunk).get(5, TimeUnit.SECONDS));
            assertFalse(disconnected.get());
        } finally {
            releaseOrdinary.countDown();
        }
    }

    @Test
    @Timeout(15)
    void checkpointNotificationCallbacksSkipFixedIpcTimeout() throws Exception {
        long shortTimeoutMs = 150L;
        try (var toChildIn = new PipedInputStream(16 * 1024);
                var toChildOut = new PipedOutputStream(toChildIn);
                var toParentIn = new PipedInputStream(16 * 1024);
                var toParentOut = new PipedOutputStream(toParentIn);
                var parent =
                        new JobProcessChannel(
                                serializer,
                                () -> toParentIn,
                                toChildOut,
                                ignored -> {},
                                shortTimeoutMs);
                var child =
                        new JobProcessChannel(
                                serializer,
                                () -> toChildIn,
                                toParentOut,
                                ignored -> {},
                                shortTimeoutMs)) {
            parent.start((command, data) -> null);
            child.start(
                    (command, data) -> {
                        if (JobProcessChannel.CHECKPOINT_CALLBACK.equals(command)) {
                            data.readObject();
                            data.readObject();
                            Thread.sleep(350L);
                            return "committed";
                        }
                        Thread.sleep(350L);
                        return "slow";
                    });

            TaskLocation location = new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 1L, 0);
            Address caller = new Address("127.0.0.1", 5801);
            assertEquals(
                    "committed",
                    parent.request(
                                    JobProcessChannel.CHECKPOINT_CALLBACK,
                                    new CheckpointFinishedOperation(location, 1L, true),
                                    caller)
                            .get(5, TimeUnit.SECONDS));
            assertEquals(
                    "committed",
                    parent.request(
                                    JobProcessChannel.CHECKPOINT_CALLBACK,
                                    new CheckpointEndOperation(location, 1L, true),
                                    caller)
                            .get(5, TimeUnit.SECONDS));
            ExecutionException timedOut =
                    assertThrows(
                            ExecutionException.class,
                            () -> parent.request("invoke", "slow").get(5, TimeUnit.SECONDS));
            assertTrue(timedOut.getCause() instanceof TimeoutException);
        }
    }
}
