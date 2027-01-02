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

package org.apache.seatunnel.engine.ipc;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelInitializer;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.engine.ipc.channel.IpcInboundHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.seatunnel.engine.ipc.IpcTestSupport.NORMAL;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SETTINGS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class IpcChannelLifecycleTest {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void startupFailureClosesOutsideTheChannelMonitor(boolean initializerFails) {
        AtomicReference<IpcChannel> owner = new AtomicReference<>();
        List<String> events = new ArrayList<>();
        RuntimeException failure = new IllegalStateException("startup");
        OutputStream pipe =
                new ByteArrayOutputStream() {
                    @Override
                    public void close() {
                        assertFalse(Thread.holdsLock(owner.get()));
                        events.add("close");
                    }
                };
        try (IpcChannel channel =
                new IpcChannel(
                        InputStream.nullInputStream(),
                        pipe,
                        SETTINGS,
                        cause -> {
                            assertFalse(Thread.holdsLock(owner.get()));
                            assertSame(failure, cause);
                            events.add("owner");
                        })) {
            owner.set(channel);
            if (initializerFails) {
                assertSame(
                        failure,
                        assertThrows(
                                IllegalStateException.class,
                                () ->
                                        channel.start(
                                                pipeline -> {
                                                    throw failure;
                                                })));
            } else {
                channel.start(
                        pipeline ->
                                pipeline.addLast(
                                        new IpcChannelHandler() {
                                            @Override
                                            public void channelActive(
                                                    IpcChannelHandlerContext ctx) {
                                                ctx.close(failure);
                                                events.add("return");
                                            }

                                            @Override
                                            public void channelInactive(
                                                    IpcChannelHandlerContext ctx, Throwable cause) {
                                                assertFalse(Thread.holdsLock(channel));
                                                assertSame(failure, cause);
                                                events.add("inactive");
                                            }
                                        }));
            }
        }
        assertEquals(
                initializerFails
                        ? List.of("owner", "close")
                        : List.of("owner", "return", "inactive", "close"),
                events);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void concurrentCloseWinsDuringStartup(boolean duringInit) {
        List<String> events = new ArrayList<>();
        ExecutorService closer = Executors.newSingleThreadExecutor();
        try (IpcChannel channel =
                new IpcChannel(
                        InputStream.nullInputStream(),
                        OutputStream.nullOutputStream(),
                        SETTINGS,
                        cause -> events.add("owner"))) {
            // A handler can depend on a peer shutdown from another thread. It must be possible
            // to return from close without waiting for this initializer or handler to return.
            Runnable close =
                    () -> {
                        try {
                            closer.submit(channel::close).get(5, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    };
            IpcChannelInitializer initializer =
                    pipeline -> {
                        if (duringInit) {
                            close.run();
                        }
                        pipeline.addLast(
                                        new IpcChannelHandler() {
                                            @Override
                                            public void channelActive(
                                                    IpcChannelHandlerContext ctx) {
                                                events.add("active");
                                                close.run();
                                                assertTrue(ctx.isInactive());
                                                ctx.fireChannelActive();
                                                events.add("return");
                                            }

                                            @Override
                                            public void channelInactive(
                                                    IpcChannelHandlerContext ctx, Throwable cause) {
                                                events.add("inactive");
                                            }
                                        })
                                .addLast(
                                        new IpcChannelHandler() {
                                            @Override
                                            public void channelActive(
                                                    IpcChannelHandlerContext ctx) {
                                                events.add("late activation");
                                            }
                                        });
                    };
            if (duringInit) {
                assertThrows(IllegalStateException.class, () -> channel.start(initializer));
                assertEquals(List.of("owner"), events);
            } else {
                channel.start(initializer);
                assertEquals(List.of("active", "owner", "return", "inactive"), events);
            }
            assertThrows(IOException.class, () -> channel.write(1));
            assertThrows(IllegalStateException.class, () -> channel.start(initializer));
        } finally {
            closer.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void registrationFreezesEvenIfInitializationFails(boolean fail) {
        AtomicReference<IpcChannelPipeline> captured = new AtomicReference<>();
        IpcChannelHandler handler = new IpcChannelHandler() {};
        IpcChannelInitializer endpoint =
                pipeline -> {
                    captured.set(pipeline.addLast(handler));
                    if (fail) {
                        throw new IllegalArgumentException("failed to install endpoint");
                    }
                };
        if (fail) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> IpcChannelPipeline.initialize(cause -> {}, endpoint));
        } else {
            IpcChannelPipeline.initialize(cause -> {}, endpoint);
        }
        assertThrows(IllegalStateException.class, () -> captured.get().addLast(handler));
    }

    @Test
    void closeInOutboundTypeSelectionSkipsWriteAndDefersTeardown() {
        List<String> events = new ArrayList<>();
        AtomicReference<IpcChannelPipeline> installed = new AtomicReference<>();
        IOException stop = new IOException("closed during selection");
        IpcOutboundHandler<Integer> sender =
                new IpcOutboundHandler<Integer>() {
                    @Override
                    public Class<Integer> outboundType() {
                        events.add("select");
                        installed.get().fireChannelInactive(stop);
                        events.add("return");
                        return Integer.class;
                    }

                    @Override
                    public void write(IpcChannelHandlerContext ctx, Integer value) {
                        events.add("write");
                    }

                    @Override
                    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                        assertSame(stop, cause);
                        events.add("inactive");
                    }
                };
        // The one-initializer overload treats all handlers as endpoints.
        IpcChannelPipeline pipeline =
                IpcChannelPipeline.initialize(cause -> {}, p -> p.addLast(sender));
        installed.set(pipeline);
        assertThrows(IOException.class, () -> pipeline.write(1));
        assertEquals(List.of("select", "return", "inactive"), events);
    }

    @Test
    void lastCallbackReturningDuringOwnerNotificationCannotTearDownEarly() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Void> resume = new CompletableFuture<>();
        CompletableFuture<Void> returned = new CompletableFuture<>();
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        IpcOutboundHandler<Integer> sender =
                new IpcOutboundHandler<Integer>() {
                    @Override
                    public Class<Integer> outboundType() {
                        return Integer.class;
                    }

                    @Override
                    public void write(IpcChannelHandlerContext ctx, Integer value) {
                        entered.countDown();
                        resume.join();
                        events.add("return");
                    }

                    @Override
                    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                        events.add("inactive");
                    }
                };
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                OutputStream.nullOutputStream(),
                                SETTINGS,
                                cause -> {
                                    events.add("owner");
                                    resume.complete(null);
                                    returned.orTimeout(5, TimeUnit.SECONDS).join();
                                    events.add("notified");
                                })) {
            channel.start(pipeline -> pipeline.addLast(sender));
            Future<?> write =
                    caller.submit(
                            () -> {
                                try {
                                    channel.write(1);
                                    return null;
                                } finally {
                                    returned.complete(null);
                                }
                            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            channel.close();
            write.get(5, TimeUnit.SECONDS);
            assertEquals(List.of("owner", "return", "notified", "inactive"), events);
        } finally {
            resume.complete(null);
            caller.shutdownNow();
        }
    }

    private enum ClosePoint {
        TYPE_SELECTION,
        IN_READ,
        FROM_READ
    }

    @ParameterizedTest
    @EnumSource(ClosePoint.class)
    void closeStopsReadAdmissionAndDefersHandlerCleanup(ClosePoint point) throws Exception {
        CountDownLatch paused = new CountDownLatch(1);
        CompletableFuture<Void> resume = new CompletableFuture<>();
        CompletableFuture<Throwable> inactive = new CompletableFuture<>();
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        IOException stop = new IOException("closed from reader");
        IpcInboundHandler<InboundFrame> handler =
                new IpcInboundHandler<InboundFrame>() {
                    private void pause() {
                        paused.countDown();
                        // transport.stop() interrupts the reader. Keep the ordering deterministic
                        // even when the endpoint is doing work that ignores interruption.
                        resume.join();
                    }

                    @Override
                    public Class<InboundFrame> inboundType() {
                        if (point == ClosePoint.TYPE_SELECTION) {
                            pause();
                        }
                        return InboundFrame.class;
                    }

                    @Override
                    public void channelRead(IpcChannelHandlerContext ctx, InboundFrame frame)
                            throws Exception {
                        events.add("read");
                        if (point == ClosePoint.FROM_READ) {
                            ctx.close(stop);
                        } else if (point == ClosePoint.IN_READ) {
                            pause();
                        }
                        ctx.fireChannelRead(frame);
                        events.add("return");
                    }

                    @Override
                    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                        events.add("inactive");
                        inactive.complete(cause);
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                new PipedOutputStream(input),
                                SETTINGS,
                                cause -> events.add("owner"))) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(handler).addLast((ctx, frame) -> events.add("late")));
            channel.write(new OutboundFrame<>(1, NORMAL, out -> {}));
            if (point != ClosePoint.FROM_READ) {
                assertTrue(paused.await(5, TimeUnit.SECONDS));
                channel.close();
                assertTrue(events.contains("owner"));
                assertFalse(inactive.isDone());
                resume.complete(null);
            }
            Throwable cause = inactive.get(5, TimeUnit.SECONDS);
            if (point == ClosePoint.FROM_READ) {
                assertSame(stop, cause);
            }
            assertEquals(
                    point == ClosePoint.TYPE_SELECTION
                            ? List.of("owner", "inactive")
                            : List.of("read", "owner", "return", "inactive"),
                    events);
        } finally {
            resume.complete(null);
        }
    }

    @Test
    void lastConcurrentWriteReleasesHandlersEvenWhenItFails() throws Exception {
        ExecutorService writers = Executors.newFixedThreadPool(2);
        CountDownLatch entered = new CountDownLatch(2);
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch last = new CountDownLatch(1);
        AtomicInteger releases = new AtomicInteger();
        IOException failure = new IOException("write failed");
        IpcOutboundHandler<CountDownLatch> handler =
                new IpcOutboundHandler<CountDownLatch>() {
                    @Override
                    public Class<CountDownLatch> outboundType() {
                        return CountDownLatch.class;
                    }

                    @Override
                    public void write(IpcChannelHandlerContext ctx, CountDownLatch gate)
                            throws Exception {
                        entered.countDown();
                        assertTrue(gate.await(5, TimeUnit.SECONDS));
                        if (gate == last) {
                            throw failure;
                        }
                    }

                    @Override
                    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                        releases.incrementAndGet();
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel =
                        new IpcChannel(
                                input, OutputStream.nullOutputStream(), SETTINGS, cause -> {})) {
            channel.start(pipeline -> pipeline.addLast(handler));
            Future<Void> success =
                    writers.submit(
                            () -> {
                                channel.write(first);
                                return null;
                            });
            Future<IOException> failed =
                    writers.submit(
                            () -> assertThrows(IOException.class, () -> channel.write(last)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            channel.close();
            first.countDown();
            success.get(5, TimeUnit.SECONDS);
            assertEquals(0, releases.get());
            last.countDown();
            assertSame(failure, failed.get(5, TimeUnit.SECONDS));
            channel.close();
            assertEquals(1, releases.get());
        } finally {
            writers.shutdownNow();
        }
    }

    @Test
    void blockedDecoderDoesNotDelayPhysicalClose() throws Exception {
        CountDownLatch reading = new CountDownLatch(1);
        CompletableFuture<Void> closed = new CompletableFuture<>();
        InputStream input =
                new InputStream() {
                    @Override
                    public int read() {
                        reading.countDown();
                        closed.join();
                        return -1;
                    }

                    @Override
                    public void close() {
                        closed.complete(null);
                    }
                };
        try (IpcChannel channel =
                new IpcChannel(input, OutputStream.nullOutputStream(), SETTINGS, cause -> {})) {
            channel.start(pipeline -> {});
            assertTrue(reading.await(5, TimeUnit.SECONDS));
            channel.close();
            assertTrue(closed.isDone());
        } finally {
            closed.complete(null);
        }
    }

    @Test
    void writerFailureAndExplicitClosePublishOnlyTheFirstCause() throws Exception {
        IOException failure = new IOException("broken pipe");
        BlockingQueue<Throwable> causes = new ArrayBlockingQueue<>(3);
        OutputStream output =
                new OutputStream() {
                    @Override
                    public void write(int value) throws IOException {
                        throw failure;
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel = new IpcChannel(input, output, SETTINGS, causes::add)) {
            channel.start(handlers -> {});
            channel.write(new OutboundFrame<>(1, NORMAL, out -> {}));
            assertSame(failure, causes.poll(5, TimeUnit.SECONDS));
            channel.close();
            assertThrows(IOException.class, () -> channel.write(1));
            assertThrows(IllegalStateException.class, () -> channel.start(handlers -> {}));
            assertTrue(causes.isEmpty());
        }
    }

    @Test
    void ownerCanUnblockAWriterBeforeClosingThePipe() throws Exception {
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch notified = new CountDownLatch(1);
        AtomicInteger closes = new AtomicInteger();
        AtomicInteger notices = new AtomicInteger();
        // Model Process.getOutputStream(): write holds the monitor needed by close and a
        // thread interrupt cannot release it. Only the owner can terminate the stalled peer.
        OutputStream pipe =
                new OutputStream() {
                    @Override
                    public synchronized void write(int value) throws IOException {
                        writing.countDown();
                        while (notified.getCount() > 0) {
                            try {
                                if (!notified.await(5, TimeUnit.SECONDS)) {
                                    throw new IOException("owner was not notified");
                                }
                            } catch (InterruptedException ignored) {
                                // A native pipe write remains blocked.
                            }
                        }
                        throw new IOException("peer terminated");
                    }

                    @Override
                    public synchronized void close() {
                        closes.incrementAndGet();
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                pipe,
                                SETTINGS,
                                cause -> {
                                    notices.incrementAndGet();
                                    notified.countDown();
                                    assertEquals(0, closes.get());
                                })) {
            channel.start(pipeline -> {});
            channel.write(new OutboundFrame<>(1, NORMAL, out -> {}));
            assertTrue(writing.await(5, TimeUnit.SECONDS));
            channel.close();
            assertEquals(1, closes.get());
            assertEquals(1, notices.get());
        } finally {
            notified.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void inactiveSurvivesFailuresBeforeAndAfterForwarding(boolean forward) throws Exception {
        List<Throwable> events = new ArrayList<>();
        RuntimeException handlerFailure = new IllegalStateException("handler");
        RuntimeException listenerFailure = new IllegalStateException("listener");
        AtomicInteger closes = new AtomicInteger();
        ByteArrayOutputStream output =
                new ByteArrayOutputStream() {
                    @Override
                    public void close() {
                        closes.incrementAndGet();
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                output,
                                SETTINGS,
                                cause -> {
                                    events.add(cause);
                                    throw listenerFailure;
                                })) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(
                                            new IpcChannelHandler() {
                                                @Override
                                                public void channelInactive(
                                                        IpcChannelHandlerContext ctx,
                                                        Throwable cause) {
                                                    if (forward) {
                                                        ctx.fireChannelInactive(cause);
                                                    }
                                                    throw handlerFailure;
                                                }
                                            })
                                    .addLast(
                                            new IpcChannelHandler() {
                                                @Override
                                                public void channelInactive(
                                                        IpcChannelHandlerContext ctx,
                                                        Throwable cause) {
                                                    assertTrue(ctx.isInactive());
                                                    assertThrows(
                                                            IOException.class,
                                                            () -> ctx.write("late"));
                                                    events.add(cause);
                                                    // Deliberately do not forward.
                                                }
                                            })
                                    .addLast(
                                            new IpcChannelHandler() {
                                                @Override
                                                public void channelInactive(
                                                        IpcChannelHandlerContext ctx,
                                                        Throwable cause) {
                                                    events.add(cause);
                                                }
                                            }));
            assertSame(listenerFailure, assertThrows(IllegalStateException.class, channel::close));
            channel.close();
            assertEquals(3, events.size());
            assertSame(events.get(0), events.get(1));
            assertSame(events.get(0), events.get(2));
            assertSame(handlerFailure, events.get(0).getSuppressed()[0]);
            assertEquals(1, closes.get());
        }
    }
}
