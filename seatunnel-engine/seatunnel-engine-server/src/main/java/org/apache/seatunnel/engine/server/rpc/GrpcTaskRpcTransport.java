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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/**
 * Sends data-plane operations to the coordinator over the gRPC engine transport.
 *
 * <p>The Hazelcast operation service completed these sends on its own internal threads. This
 * transport keeps that asynchronous shape: the blocking client call runs on a small daemon pool and
 * the caller receives a future. A failed call surfaces as {@link ClusterUnavailableException},
 * which callers already treat as retryable.
 */
@Experimental
public final class GrpcTaskRpcTransport implements TaskRpcTransport, AutoCloseable {

    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger();

    private final CoordinatorRpcClient client;
    private final ExecutorService executor;
    private final boolean ownsExecutor;

    /**
     * Creates a transport over an existing client.
     *
     * @param grpcClient client that reaches the coordinator
     * @param generation coordinator generation the worker last observed; the client passes it on
     *     every call so the receiver can fence stale senders
     */
    public GrpcTaskRpcTransport(GrpcRpcClient grpcClient, LongSupplier generation) {
        this(
                (method, payload) ->
                        grpcClient.callCoordinator(method, generation.getAsLong(), payload),
                newExecutor(),
                true);
    }

    /**
     * Creates a transport over the narrow client seam. Package-private so tests can drive it with a
     * plain function and a direct executor.
     *
     * @param client frame sender
     * @param executor executor that runs the blocking call
     * @param ownsExecutor whether {@link #close()} shuts the executor down
     */
    GrpcTaskRpcTransport(
            CoordinatorRpcClient client, ExecutorService executor, boolean ownsExecutor) {
        this.client = Objects.requireNonNull(client, "client");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.ownsExecutor = ownsExecutor;
    }

    @Override
    public java.util.concurrent.CompletableFuture<Object> callCoordinator(RpcOperation operation) {
        Objects.requireNonNull(operation, "operation");
        return java.util.concurrent.CompletableFuture.supplyAsync(
                () -> invoke(operation), executor);
    }

    private Object invoke(RpcOperation operation) {
        try {
            return operation.decodeResponse(
                    client.invoke(operation.rpcMethod(), operation.encodeRequest()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ClusterUnavailableException(
                    "Sending " + operation.rpcMethod().qualifiedName() + " was interrupted", e);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new ClusterUnavailableException(
                    "Sending "
                            + operation.rpcMethod().qualifiedName()
                            + " to the coordinator failed: "
                            + e.getMessage(),
                    e);
        }
    }

    @Override
    public void close() {
        if (ownsExecutor) {
            executor.shutdownNow();
        }
    }

    private static ExecutorService newExecutor() {
        return Executors.newCachedThreadPool(
                runnable -> {
                    Thread thread =
                            new Thread(
                                    runnable,
                                    "seatunnel-task-rpc-" + THREAD_COUNTER.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
    }
}
