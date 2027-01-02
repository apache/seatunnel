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
import org.apache.seatunnel.engine.ipc.base.AbstractIpcChannelTest;
import org.apache.seatunnel.engine.ipc.channel.CallbackAdmission;
import org.apache.seatunnel.engine.ipc.channel.DefaultCallbackLifecycle;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelInitializer;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.engine.ipc.channel.IpcFrameHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcInboundHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameDecoder;
import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;
import org.apache.seatunnel.engine.ipc.transport.IpcTransport;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.ByteChannel;
import java.nio.channels.Channels;
import java.nio.channels.spi.AbstractInterruptibleChannel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IpcChannelLifecycleTest extends AbstractIpcChannelTest {
    @FunctionalInterface
    private interface OnInactive extends IpcChannelHandler {
        @Override
        void channelInactive(IpcChannelHandlerContext ctx, Throwable cause);
    }

    @Test
    void closeBeforeStartStopsAdmissionBeforeOwnerNotification() throws IOException {
        DefaultCallbackLifecycle lifecycle = new DefaultCallbackLifecycle();
        List<Boolean> activeAtDisconnect = new ArrayList<>();
        try (IpcChannel channel =
                loopbackBuilder()
                        .callbackLifecycle(lifecycle)
                        .disconnected(cause -> activeAtDisconnect.add(lifecycle.isActive()))
                        .build()) {
            channel.close();
        }
        assertEquals(List.of(false), activeAtDisconnect);
        assertFalse(lifecycle.tryEnter());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void concurrentCloseRejectsDispatchBeforeTheLifecycleHookReturns(boolean duringInit)
            throws Exception {
        Pause stopping = new Pause();
        DefaultCallbackLifecycle lifecycle =
                new DefaultCallbackLifecycle() {
                    @Override
                    public void stopAdmission() {
                        stopping.block();
                        super.stopAdmission();
                    }
                };
        AtomicReference<CompletableFuture<Void>> closing = new AtomicReference<>();
        try (IpcChannel channel = loopbackBuilder().callbackLifecycle(lifecycle).build();
                stopping) {
            AtomicInteger late = new AtomicInteger();
            Runnable closeTwice =
                    () -> {
                        closing.set(CompletableFuture.runAsync(channel::close));
                        assertDoesNotThrow(stopping::awaitBlocked);
                        channel.close();
                    };
            OnActive next = ctx -> late.incrementAndGet();
            if (duringInit) {
                AtomicReference<IpcChannelPipeline> captured = new AtomicReference<>();
                IpcChannelInitializer initializer =
                        pipeline -> {
                            captured.set(pipeline.addLast(next));
                            // Registration must not make the chain visible to channel writers.
                            assertThrows(
                                    IOException.class, () -> channel.write(emptyFrame(1, NORMAL)));
                            closeTwice.run();
                            pipeline.fireChannelActive();
                        };
                assertThrows(IllegalStateException.class, () -> channel.start(initializer));
                assertThrows(IOException.class, () -> captured.get().write(emptyFrame(1, NORMAL)));
            } else {
                OnActive active =
                        ctx -> {
                            closeTwice.run();
                            assertThrows(IOException.class, () -> ctx.write(emptyFrame(1, NORMAL)));
                            ctx.fireChannelActive();
                            assertDoesNotThrow(() -> ctx.fireChannelRead("late"));
                        };
                channel.start(p -> p.addLast(active).addLast(next));
            }
            assertEquals(0, late.get());
        }
        await(closing.get());
        assertFalse(lifecycle.isActive());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void injectedLifecycleSharesTheStopSignalAndDefersCleanup(boolean failOnStop) throws Exception {
        List<String> events = new ArrayList<>();
        AtomicReference<IpcChannel> owner = new AtomicReference<>();
        AtomicInteger transportEntries = new AtomicInteger();
        IOException cause = new IOException("closed during activation");
        RuntimeException failure = new IllegalStateException("stop failed");
        DefaultCallbackLifecycle lifecycle =
                new DefaultCallbackLifecycle() {
                    @Override
                    public CallbackAdmission transportAdmission() {
                        events.add("bind");
                        return () -> {
                            transportEntries.incrementAndGet();
                            return isActive();
                        };
                    }

                    @Override
                    public void stopAdmission() {
                        assertFalse(Thread.holdsLock(owner.get()));
                        super.stopAdmission();
                        events.add("stop");
                        if (failOnStop) {
                            throw failure;
                        }
                    }
                };
        try (IpcChannel channel =
                loopbackBuilder()
                        .callbackLifecycle(lifecycle)
                        .disconnected(
                                error -> {
                                    assertSame(cause, error);
                                    assertFalse(lifecycle.isActive());
                                    events.add("owner");
                                })
                        .build()) {
            owner.set(channel);
            OnActive active =
                    ctx -> {
                        assertTrue(transportEntries.get() > 0);
                        ctx.close(cause);
                        events.add("return");
                    };
            OnInactive inactive = (ctx, error) -> events.add("inactive");
            channel.start(p -> p.addLast(active).addLast(inactive));
        }
        assertEquals(List.of("bind", "stop", "owner", "return", "inactive"), events);
        if (failOnStop) {
            assertSame(failure, cause.getSuppressed()[0]);
        } else {
            assertEquals(0, cause.getSuppressed().length);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void startupFailureClosesOutsideTheChannelMonitor(boolean initializerFails) {
        AtomicReference<IpcChannel> owner = new AtomicReference<>();
        DefaultCallbackLifecycle lifecycle = new DefaultCallbackLifecycle();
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
                IpcChannel.builder(InputStream.nullInputStream(), pipe)
                        .settings(SETTINGS)
                        .callbackLifecycle(lifecycle)
                        .disconnected(
                                cause -> {
                                    assertFalse(Thread.holdsLock(owner.get()));
                                    assertFalse(lifecycle.isActive());
                                    assertSame(failure, cause);
                                    events.add("owner");
                                })
                        .build()) {
            owner.set(channel);
            IpcChannelInitializer initializer =
                    pipeline -> {
                        pipeline.addLast(
                                new IpcChannelHandler() {
                                    @Override
                                    public void channelActive(IpcChannelHandlerContext ctx) {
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
                                });
                        if (initializerFails) {
                            throw failure;
                        }
                    };
            if (initializerFails) {
                assertSame(
                        failure,
                        assertThrows(
                                IllegalStateException.class, () -> channel.start(initializer)));
            } else {
                channel.start(initializer);
            }
        }
        assertEquals(
                initializerFails
                        ? List.of("owner", "close")
                        : List.of("owner", "return", "inactive", "close"),
                events);
    }

    @Test
    void failedActivationReleasesResourcesAndNotifiesUnstartedHandlers() throws IOException {
        IpcBudget budget = new IpcBudget(1, 1);
        IllegalStateException failure = new IllegalStateException("activation");
        IpcChannelHandler first =
                new IpcChannelHandler() {
                    private IpcBudget.Reservation reservation;

                    @Override
                    public void channelActive(IpcChannelHandlerContext ctx) {
                        reservation = budget.acquire(1);
                        throw failure;
                    }

                    @Override
                    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                        if (reservation != null) {
                            reservation.close();
                        }
                    }
                };
        List<Throwable> inactive = new ArrayList<>();
        OnInactive next = (ctx, cause) -> inactive.add(cause);
        try (IpcChannel channel = loopbackBuilder().build()) {
            IpcChannelInitializer initializer = pipeline -> pipeline.addLast(first).addLast(next);
            assertSame(
                    failure,
                    assertThrows(IllegalStateException.class, () -> channel.start(initializer)));
            // Startup failure alone must return the slot and byte before an explicit close.
            assertDoesNotThrow(() -> budget.acquire(1).close());
        }
        assertEquals(List.of(failure), inactive);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void concurrentCloseWinsDuringStartup(boolean duringInit) {
        List<String> events = new ArrayList<>();
        try (IpcChannel channel =
                new IpcChannel(
                        InputStream.nullInputStream(),
                        OutputStream.nullOutputStream(),
                        SETTINGS,
                        cause -> events.add("owner"))) {
            // A handler can depend on a peer shutdown from another thread. It must be possible
            // to return from close without waiting for this initializer or handler to return.
            Runnable close = () -> await(CompletableFuture.runAsync(channel::close));
            OnActive late = ctx -> events.add("late activation");
            IpcChannelHandler handler =
                    new IpcChannelHandler() {
                        @Override
                        public void channelActive(IpcChannelHandlerContext ctx) {
                            events.add("active");
                            close.run();
                            assertTrue(ctx.isInactive());
                            ctx.fireChannelActive();
                            events.add("return");
                        }

                        @Override
                        public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                            events.add("inactive");
                        }
                    };
            IpcChannelInitializer initializer =
                    pipeline -> {
                        pipeline.addLast(handler);
                        if (duringInit) {
                            close.run();
                        }
                        pipeline.addLast(late);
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
                    () -> IpcChannelPipeline.initialize(cause -> {}, p -> {}, endpoint));
        } else {
            IpcChannelPipeline.initialize(cause -> {}, p -> {}, endpoint);
        }
        assertThrows(IllegalStateException.class, () -> captured.get().addLast(handler));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeDuringAdmissionOrSelectionSkipsWriteAndDefersTeardown(boolean duringAdmission) {
        List<String> events = new ArrayList<>();
        AtomicReference<IpcChannelPipeline> installed = new AtomicReference<>();
        IOException stop = new IOException("closed during selection");
        IpcOutboundHandler<Integer> sender =
                new IpcOutboundHandler<Integer>() {
                    @Override
                    public Integer matchOutbound(Object message) {
                        events.add("select");
                        installed.get().fireChannelInactive(stop);
                        events.add("return");
                        return IpcOutboundHandler.match(Integer.class, message);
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
        IpcChannelInitializer endpoint = p -> p.addLast(sender);
        if (duringAdmission) {
            DefaultCallbackLifecycle lifecycle =
                    new DefaultCallbackLifecycle() {
                        @Override
                        public boolean tryEnter() {
                            boolean entered = super.tryEnter();
                            installed.get().fireChannelInactive(stop);
                            events.add("admitted");
                            return entered;
                        }
                    };
            installed.set(IpcChannelPipeline.initialize(cause -> {}, lifecycle, p -> {}, endpoint));
        } else {
            installed.set(IpcChannelPipeline.initialize(cause -> {}, p -> {}, endpoint));
        }
        assertThrows(IOException.class, () -> installed.get().write(1));
        if (duringAdmission) {
            assertEquals(List.of("admitted", "inactive"), events);
        } else {
            assertEquals(List.of("select", "return", "inactive"), events);
        }
    }

    @Test
    void lastCallbackReturningDuringOwnerNotificationCannotTearDownEarly() throws Exception {
        Pause writePause = new Pause();
        CompletableFuture<Void> returned = new CompletableFuture<>();
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        IpcOutboundHandler<Integer> sender =
                new IpcOutboundHandler<Integer>() {
                    @Override
                    public Integer matchOutbound(Object message) {
                        return IpcOutboundHandler.match(Integer.class, message);
                    }

                    @Override
                    public void write(IpcChannelHandlerContext ctx, Integer value) {
                        writePause.block();
                        events.add("return");
                    }

                    @Override
                    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                        events.add("inactive");
                    }
                };
        try (IpcChannel channel =
                        loopback(
                                cause -> {
                                    events.add("owner");
                                    writePause.resume();
                                    await(returned);
                                    events.add("notified");
                                });
                writePause) {
            channel.start(pipeline -> pipeline.addLast(sender));
            CompletableFuture<Void> write =
                    CompletableFuture.runAsync(() -> assertDoesNotThrow(() -> channel.write(1)));
            write.whenComplete((ignored, error) -> returned.complete(null));
            writePause.awaitBlocked();
            channel.close();
            await(write);
            assertEquals(List.of("owner", "return", "notified", "inactive"), events);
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
        Pause reader = new Pause();
        CompletableFuture<Throwable> inactive = new CompletableFuture<>();
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        IOException stop = new IOException("closed from reader");
        IpcInboundHandler<InboundFrame> handler =
                new IpcInboundHandler<InboundFrame>() {
                    @Override
                    public Class<InboundFrame> inboundType() {
                        if (point == ClosePoint.TYPE_SELECTION) {
                            reader.block();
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
                            reader.block();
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
        try (IpcChannel channel = loopback(cause -> events.add("owner"));
                reader) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(handler).addLast((ctx, frame) -> events.add("late")));
            channel.write(emptyFrame(1, NORMAL));
            if (point != ClosePoint.FROM_READ) {
                reader.awaitBlocked();
                channel.close();
                assertTrue(events.contains("owner"));
                assertFalse(inactive.isDone());
                reader.resume();
            }
            Throwable cause = await(inactive);
            if (point == ClosePoint.FROM_READ) {
                assertSame(stop, cause);
            }
            assertEquals(
                    point == ClosePoint.TYPE_SELECTION
                            ? List.of("owner", "inactive")
                            : List.of("read", "owner", "return", "inactive"),
                    events);
        }
    }

    @Test
    void lastConcurrentWriteReleasesHandlersEvenWhenItFails() throws Exception {
        CountDownLatch entered = new CountDownLatch(2);
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch last = new CountDownLatch(1);
        AtomicInteger releases = new AtomicInteger();
        IOException failure = new IOException("write failed");
        IpcOutboundHandler<CountDownLatch> handler =
                new IpcOutboundHandler<CountDownLatch>() {
                    @Override
                    public CountDownLatch matchOutbound(Object message) {
                        return IpcOutboundHandler.match(CountDownLatch.class, message);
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
        try (IpcChannel channel = sender(OutputStream.nullOutputStream(), cause -> {})) {
            channel.start(pipeline -> pipeline.addLast(handler));
            CompletableFuture<Void> success =
                    CompletableFuture.runAsync(
                            () -> assertDoesNotThrow(() -> channel.write(first)));
            CompletableFuture<IOException> failed =
                    CompletableFuture.supplyAsync(
                            () -> assertThrows(IOException.class, () -> channel.write(last)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            channel.close();
            first.countDown();
            await(success);
            assertEquals(0, releases.get());
            last.countDown();
            assertSame(failure, await(failed));
            channel.close();
            assertEquals(1, releases.get());
        } finally {
            first.countDown();
            last.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void blockedDecoderDoesNotDelayPhysicalClose(boolean standalone) throws Exception {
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
        try {
            if (standalone) {
                IpcTransport transport =
                        new IpcTransport(
                                input, OutputStream.nullOutputStream(), SETTINGS.framingProfile());
                IpcChannelPipeline pipeline =
                        IpcChannelPipeline.initialize(
                                cause -> {},
                                p -> p.addLast(transport).addLast(new IpcFrameDecoder(SETTINGS)),
                                p -> {});
                IOException cause = new IOException("closed while reading");
                try {
                    pipeline.fireChannelActive();
                    assertTrue(reading.await(5, TimeUnit.SECONDS));
                } finally {
                    pipeline.stopAdmission();
                    transport.stop();
                    pipeline.fireChannelInactive(cause, () -> transport.close(cause));
                }
            } else {
                try (IpcChannel channel =
                        new IpcChannel(
                                input, OutputStream.nullOutputStream(), SETTINGS, cause -> {})) {
                    channel.start(pipeline -> {});
                    assertTrue(reading.await(5, TimeUnit.SECONDS));
                }
            }
            assertTrue(closed.isDone());
        } finally {
            closed.complete(null);
        }
    }

    @Test
    void writerFailureAndExplicitClosePublishOnlyTheFirstCause() throws Exception {
        IOException failure = new IOException("broken pipe");
        BlockingQueue<Throwable> causes = new ArrayBlockingQueue<>(3);
        OutputStream output = failingOutput(failure);
        try (IpcChannel channel = sender(output, causes::add)) {
            channel.start(handlers -> {});
            channel.write(emptyFrame(1, NORMAL));
            assertSame(failure, causes.poll(5, TimeUnit.SECONDS));
            channel.close();
            assertThrows(IOException.class, () -> channel.write(1));
            assertThrows(IllegalStateException.class, () -> channel.start(handlers -> {}));
            assertTrue(causes.isEmpty());
        }
    }

    @Test
    void ownerCanUnblockAWriterBeforeClosingThePipe() throws Exception {
        Pause writing = new Pause();
        AtomicInteger closes = new AtomicInteger();
        AtomicInteger notices = new AtomicInteger();
        // Model Process.getOutputStream(): write holds the monitor needed by close and a
        // thread interrupt cannot release it. Only the owner can terminate the stalled peer.
        OutputStream pipe =
                new OutputStream() {
                    @Override
                    public synchronized void write(int value) throws IOException {
                        writing.block();
                        throw new IOException("peer terminated");
                    }

                    @Override
                    public synchronized void close() {
                        closes.incrementAndGet();
                    }
                };
        try (IpcChannel channel =
                        sender(
                                pipe,
                                cause -> {
                                    notices.incrementAndGet();
                                    writing.resume();
                                    assertEquals(0, closes.get());
                                });
                writing) {
            channel.start(pipeline -> {});
            channel.write(emptyFrame(1, NORMAL));
            writing.awaitBlocked();
            channel.close();
            assertEquals(1, closes.get());
            assertEquals(1, notices.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void ownerIsNotifiedBeforeInterruptClosesBlockedNio(boolean writing) throws Exception {
        List<Boolean> openAtNotification = new ArrayList<>();
        try (BlockedChannel nio = new BlockedChannel()) {
            IpcChannel.Builder builder;
            if (writing) {
                builder = IpcChannel.builder(idleInput(), Channels.newOutputStream(nio));
            } else {
                builder =
                        IpcChannel.builder(
                                Channels.newInputStream(nio), OutputStream.nullOutputStream());
            }
            try (IpcChannel channel =
                    builder.settings(SETTINGS)
                            .disconnected(cause -> openAtNotification.add(nio.isOpen()))
                            .build()) {
                channel.start(pipeline -> {});
                if (writing) {
                    channel.write(emptyFrame(1, NORMAL));
                }
                nio.blocked.awaitBlocked();
                channel.close();
                assertEquals(List.of(true), openAtNotification);
                assertFalse(nio.isOpen());
            }
        }
    }

    @Test
    void failingOwnerStillInterruptsTheReaderBeforeHandlerCleanup() throws Exception {
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> inactive = new CompletableFuture<>();
        RuntimeException failure = new IllegalStateException("owner failed");
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        try (IpcChannel channel =
                loopback(
                        cause -> {
                            events.add("owner");
                            throw failure;
                        })) {
            IpcFrameHandler reader =
                    (ctx, frame) -> {
                        reading.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException interrupted) {
                            events.add("interrupt");
                        }
                    };
            OnInactive cleanup = (ctx, cause) -> inactive.complete(null);
            channel.start(pipeline -> pipeline.addLast(reader).addLast(cleanup));
            channel.write(emptyFrame(1, NORMAL));
            assertTrue(reading.await(5, TimeUnit.SECONDS));
            assertSame(failure, assertThrows(IllegalStateException.class, channel::close));
            await(inactive);
            assertEquals(List.of("owner", "interrupt"), events);
        } finally {
            release.countDown();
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
        try (IpcChannel channel =
                sender(
                        output,
                        cause -> {
                            events.add(cause);
                            throw listenerFailure;
                        })) {
            OnInactive failing =
                    (ctx, cause) -> {
                        if (forward) {
                            ctx.fireChannelInactive(cause);
                        }
                        throw handlerFailure;
                    };
            OnInactive consuming =
                    (ctx, cause) -> {
                        assertTrue(ctx.isInactive());
                        assertThrows(IOException.class, () -> ctx.write("late"));
                        events.add(cause); // Deliberately do not forward.
                    };
            OnInactive last = (ctx, cause) -> events.add(cause);
            channel.start(pipeline -> pipeline.addLast(failing).addLast(consuming).addLast(last));
            assertSame(listenerFailure, assertThrows(IllegalStateException.class, channel::close));
            channel.close();
            assertEquals(3, events.size());
            assertSame(events.get(0), events.get(1));
            assertSame(events.get(0), events.get(2));
            assertSame(handlerFailure, events.get(0).getSuppressed()[0]);
            assertEquals(1, closes.get());
        }
    }

    /**
     * Register the JDK interrupt hook before signalling the test, without relying on pipe capacity.
     */
    private static final class BlockedChannel extends AbstractInterruptibleChannel
            implements ByteChannel {
        private final Pause blocked = new Pause();

        @Override
        public int read(ByteBuffer dst) throws IOException {
            return block();
        }

        @Override
        public int write(ByteBuffer src) throws IOException {
            return block();
        }

        private int block() throws IOException {
            begin();
            try {
                blocked.block();
            } finally {
                end(false);
            }
            return 0;
        }

        @Override
        protected void implCloseChannel() {
            blocked.resume();
        }
    }
}
