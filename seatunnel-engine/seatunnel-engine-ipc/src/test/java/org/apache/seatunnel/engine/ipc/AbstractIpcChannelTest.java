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
import org.apache.seatunnel.engine.ipc.channel.IpcFrameHandler;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameDecoder;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameEncoder;
import org.apache.seatunnel.engine.ipc.flow.DefaultIpcBudgetPolicy;
import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetPolicy;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.transport.DefaultIpcWriteScheduler;
import org.apache.seatunnel.engine.ipc.transport.IpcTransport;
import org.apache.seatunnel.engine.ipc.transport.IpcWriteScheduler;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real streams and codecs. Each test controls registration, activation and shutdown. */
abstract class AbstractIpcChannelTest extends AbstractIpcTest {
    static <T> T await(Future<T> result) {
        return assertDoesNotThrow(() -> result.get(5, TimeUnit.SECONDS));
    }

    static IpcChannel loopback(Consumer<Throwable> disconnected) throws IOException {
        PipedInputStream input = new PipedInputStream();
        return new IpcChannel(input, new PipedOutputStream(input), SETTINGS, disconnected);
    }

    static IpcChannel loopback(
            IpcWriteScheduler<?> scheduler,
            IpcBudgetPolicy policy,
            Consumer<Throwable> disconnected)
            throws IOException {
        PipedInputStream input = new PipedInputStream();
        return new IpcChannel(
                input, new PipedOutputStream(input), SETTINGS, scheduler, policy, disconnected);
    }

    // A connected pipe with no writes keeps the reader blocked until the transport stops it.
    static PipedInputStream idleInput() throws IOException {
        return new PipedInputStream(new PipedOutputStream());
    }

    static IpcChannelInitializer onFrame(IpcFrameHandler handler) {
        return pipeline -> pipeline.addLast(handler);
    }

    /** A finite stream reports EOF only after all synchronous callbacks have returned. */
    static Throwable read(
            InputStream input, IntFunction<IpcBudget> pools, IpcFrameHandler handler) {
        CompletableFuture<Throwable> closed = new CompletableFuture<>();
        IpcBudgetPolicy policy =
                new DefaultIpcBudgetPolicy(SETTINGS)
                        .withInbound(type -> Optional.ofNullable(pools.apply(type)));
        OutputStream sink = OutputStream.nullOutputStream();
        DefaultIpcWriteScheduler scheduler = new DefaultIpcWriteScheduler();
        try (IpcChannel channel =
                new IpcChannel(input, sink, SETTINGS, scheduler, policy, closed::complete)) {
            channel.start(onFrame(handler));
            return await(closed);
        }
    }

    static IpcChannel sender(OutputStream output, Consumer<Throwable> disconnected)
            throws IOException {
        return new IpcChannel(idleInput(), output, SETTINGS, disconnected);
    }

    static OutputStream failingOutput(IOException failure) {
        return new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                throw failure;
            }
        };
    }

    @FunctionalInterface
    interface OnActive extends IpcChannelHandler {
        @Override
        void channelActive(IpcChannelHandlerContext ctx);
    }

    /** A one-shot pause that survives transport interrupts and unblocks on test failure. */
    static final class Pause implements AutoCloseable {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CompletableFuture<Void> resumed = new CompletableFuture<>();

        void block() {
            entered.countDown();
            resumed.orTimeout(5, TimeUnit.SECONDS).join();
        }

        void awaitBlocked() throws InterruptedException {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
        }

        void resume() {
            resumed.complete(null);
        }

        @Override
        public void close() {
            resume();
        }
    }

    /** Expose the real pipeline so tests can preload it and inspect failures before shutdown. */
    static final class WriterFixture implements AutoCloseable {
        final CompletableFuture<Throwable> disconnected = new CompletableFuture<>();
        final IpcFramingProfile profile;
        final IpcChannelPipeline pipeline;
        private final IpcTransport transport;

        WriterFixture(OutputStream output) throws IOException {
            this(output, new IpcFramingProfile(SETTINGS), new DefaultIpcWriteScheduler());
        }

        WriterFixture(
                OutputStream output, IpcFramingProfile profile, IpcWriteScheduler<?> scheduler)
                throws IOException {
            this.profile = profile;
            transport = new IpcTransport(idleInput(), output, profile, scheduler);
            IpcFrameDecoder decoder = new IpcFrameDecoder(profile, SETTINGS.maxMessageBytes);
            IpcFrameEncoder encoder = new IpcFrameEncoder(SETTINGS);
            pipeline =
                    IpcChannelPipeline.initialize(
                            disconnected::complete,
                            handlers ->
                                    handlers.addLast(transport).addLast(decoder).addLast(encoder),
                            endpoint -> {});
        }

        @Override
        public void close() {
            transport.close(disconnected.getNow(new IOException("test complete")));
        }
    }
}
