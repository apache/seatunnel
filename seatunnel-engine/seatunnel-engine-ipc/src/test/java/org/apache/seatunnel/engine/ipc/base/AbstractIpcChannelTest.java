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

package org.apache.seatunnel.engine.ipc.base;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.ipc.IpcChannel;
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
public abstract class AbstractIpcChannelTest extends AbstractIpcTest {
    protected static <T> T await(Future<T> result) {
        return assertDoesNotThrow(() -> result.get(5, TimeUnit.SECONDS));
    }

    protected static IpcChannel loopback(Consumer<Throwable> disconnected) throws IOException {
        return loopbackBuilder().disconnected(disconnected).build();
    }

    protected static IpcChannel.Builder loopbackBuilder() throws IOException {
        PipedInputStream input = new PipedInputStream();
        return IpcChannel.builder(input, new PipedOutputStream(input)).settings(SETTINGS);
    }

    /** A connected pipe with no writes keeps the reader blocked until the transport stops it. */
    protected static PipedInputStream idleInput() throws IOException {
        return new PipedInputStream(new PipedOutputStream());
    }

    protected static IpcChannelInitializer onFrame(IpcFrameHandler handler) {
        return pipeline -> pipeline.addLast(handler);
    }

    /** A finite stream reports EOF only after all synchronous callbacks have returned. */
    protected static Throwable read(
            InputStream input, IntFunction<IpcBudget> pools, IpcFrameHandler handler) {
        CompletableFuture<Throwable> closed = new CompletableFuture<>();
        IpcBudgetPolicy policy =
                new DefaultIpcBudgetPolicy(SETTINGS)
                        .withInbound(type -> Optional.ofNullable(pools.apply(type)));
        OutputStream sink = OutputStream.nullOutputStream();
        try (IpcChannel channel =
                IpcChannel.builder(input, sink)
                        .settings(SETTINGS)
                        .budgetPolicy(policy)
                        .disconnected(closed::complete)
                        .build()) {
            channel.start(onFrame(handler));
            return await(closed);
        }
    }

    protected static IpcChannel sender(OutputStream output, Consumer<Throwable> disconnected)
            throws IOException {
        return new IpcChannel(idleInput(), output, SETTINGS, disconnected);
    }

    protected static OutputStream failingOutput(IOException failure) {
        return new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                throw failure;
            }
        };
    }

    @FunctionalInterface
    protected interface OnActive extends IpcChannelHandler {
        @Override
        void channelActive(IpcChannelHandlerContext ctx);
    }

    /** A one-shot pause that survives transport interrupts and unblocks on test failure. */
    protected static final class Pause implements AutoCloseable {
        public Pause() {}

        private final CountDownLatch entered = new CountDownLatch(1);
        private final CompletableFuture<Void> resumed = new CompletableFuture<>();

        public void block() {
            entered.countDown();
            resumed.orTimeout(5, TimeUnit.SECONDS).join();
        }

        public void awaitBlocked() throws InterruptedException {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
        }

        public void resume() {
            resumed.complete(null);
        }

        @Override
        public void close() {
            resume();
        }
    }

    /** Expose the real pipeline so tests can preload it and inspect failures before shutdown. */
    protected static final class WriterFixture implements AutoCloseable {
        public final CompletableFuture<Throwable> disconnected = new CompletableFuture<>();
        public final IpcFramingProfile profile;
        public final IpcChannelPipeline pipeline;
        private final IpcTransport transport;

        public WriterFixture(OutputStream output) throws IOException {
            this(output, Object.class, new DefaultIpcWriteScheduler());
        }

        public <K> WriterFixture(
                OutputStream output, Class<K> keyType, IpcWriteScheduler<K> scheduler)
                throws IOException {
            this(output, SETTINGS.framingProfile(), keyType, scheduler);
        }

        /** Only the mismatched-encoder test supplies different wire limits to the transport. */
        public <K> WriterFixture(
                OutputStream output,
                IpcFramingProfile transportProfile,
                Class<K> keyType,
                IpcWriteScheduler<K> scheduler)
                throws IOException {
            profile = transportProfile;
            transport = new IpcTransport(idleInput(), output, profile, keyType, scheduler);
            IpcFrameDecoder decoder = new IpcFrameDecoder(SETTINGS);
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
