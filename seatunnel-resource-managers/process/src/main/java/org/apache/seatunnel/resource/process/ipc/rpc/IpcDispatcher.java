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

package org.apache.seatunnel.resource.process.ipc.rpc;

import org.apache.seatunnel.shade.com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.resource.process.ipc.channel.IpcFrameHandler;
import org.apache.seatunnel.resource.process.ipc.protocol.InboundFrame;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcLane;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcReply;
import org.apache.seatunnel.resource.process.ipc.protocol.TrafficClass;

import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Transfers inbound requests from the pipe reader to bounded execution pools.
 *
 * <p>Task calls can synchronously invoke the peer. Lease, control and checkpoint calls use separate
 * lanes so they can progress while ordinary task handlers wait. Reply correlation runs earlier in
 * the chain and never queues behind a task.
 */
public final class IpcDispatcher implements IpcFrameHandler {
    private final Map<IpcLane, ThreadPoolExecutor> executors;
    private final int failureLimit;

    public IpcDispatcher(IpcSettings settings) {
        failureLimit = Math.min(settings.frameLimit(TrafficClass.LEASE), settings.controlBytes());
        int pending = settings.maxPending();
        // Queue checkpoint fan-out separately. Control and renewal must still progress while
        // ordinary handlers are blocked in a nested call or callbacks wait on a checkpoint.
        executors =
                Map.of(
                        IpcLane.ORDINARY,
                                pool(
                                        "handler",
                                        0,
                                        settings.handlerThreads(),
                                        new SynchronousQueue<>()),
                        IpcLane.CHECKPOINT,
                                pool(
                                        "checkpoint",
                                        settings.checkpointHandlerThreads(),
                                        settings.checkpointHandlerThreads(),
                                        new ArrayBlockingQueue<>(pending)),
                        IpcLane.CONTROL, pool("control", 1, 1, new ArrayBlockingQueue<>(pending)),
                        IpcLane.LEASE, pool("lease", 1, 1, new ArrayBlockingQueue<>(4)));
        executors.get(IpcLane.CHECKPOINT).allowCoreThreadTimeOut(true);
    }

    private static ThreadPoolExecutor pool(
            String name, int core, int max, BlockingQueue<Runnable> queue) {
        return new ThreadPoolExecutor(
                core,
                max,
                30,
                TimeUnit.SECONDS,
                queue,
                new ThreadFactoryBuilder()
                        .setDaemon(true)
                        .setNameFormat("job-ipc-" + name + "-%d")
                        .build());
    }

    /**
     * Submits an inbound request to its execution lane without blocking the reader.
     *
     * <p>Queue rejection occurs before the handler sees the payload. Only that path emits BUSY,
     * allowing the caller to distinguish rejection from a failed operation that may have changed
     * state.
     *
     * @param ctx position from which task handling and replies continue
     * @param frame decoded request whose byte reservation is transferred to the selected lane
     * @return {@code null} because the lane sends the reply asynchronously
     * @throws Exception if a rejection cannot be returned to the peer
     */
    @Override
    public IpcReply<?> channelRead(IpcChannelHandlerContext ctx, InboundFrame frame)
            throws Exception {
        try {
            executors.get(frame.type.lane).execute(() -> dispatch(ctx, frame));
        } catch (RejectedExecutionException busy) {
            frame.close();
            ctx.write(
                    new IpcReply<>(
                            frame, IpcMessage.BUSY, "Job process busy handling " + frame.type));
        }
        return null;
    }

    /**
     * Closes the input frame after handling and sends one reply from this context. An application
     * exception becomes FAILURE. A write failure invalidates the channel because the peer can no
     * longer learn the outcome.
     */
    private void dispatch(IpcChannelHandlerContext ctx, InboundFrame frame) {
        IpcReply<?> reply;
        try (frame) {
            reply = ctx.fireChannelRead(frame);
            if (reply == null) {
                throw new IllegalStateException("No reply for " + frame.type);
            }
        } catch (Exception failure) {
            reply = IpcReply.failure(frame, failure, failureLimit);
        }
        try {
            ctx.write(reply);
        } catch (Exception failure) {
            ctx.close(failure);
        }
    }

    /** Stops all dispatch lanes before propagating disconnect to the endpoint. */
    @Override
    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
        executors.values().forEach(ThreadPoolExecutor::shutdownNow);
        ctx.fireChannelInactive(cause);
    }
}
