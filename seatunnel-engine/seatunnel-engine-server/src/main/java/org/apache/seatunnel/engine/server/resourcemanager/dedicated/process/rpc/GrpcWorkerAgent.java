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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerAgent;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerLaunchRequest;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerProcessInfo;

import java.util.List;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Agent view over the engine gRPC transport.
 *
 * <p>It has no logic of its own: it encodes the request, calls the host's agent and decodes the
 * answer, so the driver works the same against a local agent and a remote one. Transport and
 * application failures reach the caller as engine exceptions, never as gRPC classes.
 */
@Experimental
public final class GrpcWorkerAgent implements WorkerAgent {

    private final String hostId;
    private final String address;
    private final GrpcRpcClient client;
    private final LongSupplier generation;

    /**
     * Creates the remote view of one host's agent.
     *
     * @param hostId host the agent runs on, as reported by the placement ledger
     * @param address {@code host:port} of the agent's RPC server
     * @param client shared client that owns channels and redirects
     * @param generation supplies the coordinator generation to stamp on each call
     */
    public GrpcWorkerAgent(
            String hostId, String address, GrpcRpcClient client, LongSupplier generation) {
        this.hostId = requireText(hostId, "hostId");
        this.address = requireText(address, "address");
        this.client = Objects.requireNonNull(client, "client");
        this.generation = Objects.requireNonNull(generation, "generation");
    }

    public String getHostId() {
        return hostId;
    }

    @Override
    public void launch(WorkerLaunchRequest request) {
        client.call(
                address,
                WorkerAgentRpc.LAUNCH,
                generation.getAsLong(),
                WorkerAgentRpc.encodeLaunch(request));
    }

    @Override
    public void terminate(String resourceId) {
        client.call(
                address,
                WorkerAgentRpc.TERMINATE,
                generation.getAsLong(),
                WorkerAgentRpc.encodeTerminate(resourceId));
    }

    @Override
    public List<WorkerProcessInfo> processes() {
        byte[] reply =
                client.call(
                        address,
                        WorkerAgentRpc.PROCESSES,
                        generation.getAsLong(),
                        WorkerAgentRpc.encodeProcessesRequest());
        return WorkerAgentRpc.decodeProcesses(reply);
    }

    private static String requireText(String value, String field) {
        Objects.requireNonNull(value, field + " must not be null");
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }
}
