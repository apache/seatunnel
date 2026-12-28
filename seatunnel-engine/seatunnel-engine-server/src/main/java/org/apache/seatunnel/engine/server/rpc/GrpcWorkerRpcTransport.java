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
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;

import com.hazelcast.cluster.Address;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/**
 * Sends coordinator operations to quorum workers over the engine gRPC transport.
 *
 * <p>The worker address stored in a slot profile is {@code host:rpc-port}, so the transport can
 * turn it into the worker's engine RPC listener without a directory lookup. The blocking client
 * call runs on a small daemon pool, keeping the asynchronous shape of the Hazelcast invocation the
 * callers were written against.
 */
@Experimental
public final class GrpcWorkerRpcTransport implements WorkerRpcTransport, AutoCloseable {

    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger();

    private final WorkerRpcClient client;
    private final ExecutorService executor;
    private final boolean ownsExecutor;

    /**
     * Creates a transport over an existing client.
     *
     * @param grpcClient client that reaches workers directly
     * @param generation coordinator generation sent with every call so the worker can fence stale
     *     senders
     */
    public GrpcWorkerRpcTransport(GrpcRpcClient grpcClient, LongSupplier generation) {
        this(
                (address, method, payload) ->
                        grpcClient.call(address, method, generation.getAsLong(), payload),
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
    GrpcWorkerRpcTransport(WorkerRpcClient client, ExecutorService executor, boolean ownsExecutor) {
        this.client = Objects.requireNonNull(client, "client");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.ownsExecutor = ownsExecutor;
    }

    @Override
    public java.util.concurrent.CompletableFuture<Object> callWorker(
            Address worker, RpcOperation operation) {
        Objects.requireNonNull(worker, "worker");
        Objects.requireNonNull(operation, "operation");
        return java.util.concurrent.CompletableFuture.supplyAsync(
                () -> invoke(worker, operation), executor);
    }

    private Object invoke(Address worker, RpcOperation operation) {
        String address = worker.getHost() + ":" + worker.getPort();
        try {
            return operation.decodeResponse(
                    client.call(address, operation.rpcMethod(), operation.encodeRequest()));
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new ClusterUnavailableException(
                    "Sending "
                            + operation.rpcMethod().qualifiedName()
                            + " to worker "
                            + address
                            + " failed: "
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
                                    "seatunnel-worker-rpc-" + THREAD_COUNTER.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /** Sends one encoded call and returns the response frame. */
    @FunctionalInterface
    interface WorkerRpcClient {

        byte[] call(String address, RpcMethod method, byte[] payload) throws Exception;
    }
}
