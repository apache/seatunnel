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
import org.apache.seatunnel.engine.cluster.rpc.RpcRegistry;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerAgent;

import java.util.Objects;

/**
 * Registers the worker agent's control surface in the engine RPC registry.
 *
 * <p>The host that runs an agent registers these three handlers once; the gRPC server exposes them
 * to the coordinator's client and the in-memory dispatcher exposes them to tests. The handlers are
 * thin: validate the frame, call the agent, encode the answer. Failure handling stays in the
 * transport, so a launch limit is reported like any other engine RPC error.
 */
@Experimental
public final class WorkerAgentRpcService {

    private static final byte[] EMPTY = new byte[0];

    private WorkerAgentRpcService() {}

    /**
     * Registers launch, terminate and process listing for one agent.
     *
     * @param registry transport-neutral registry of the host
     * @param agent agent that owns the child processes on that host
     * @throws IllegalStateException when one of the methods is already registered
     */
    public static void register(RpcRegistry registry, WorkerAgent agent) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(agent, "agent");
        registry.register(
                WorkerAgentRpc.LAUNCH,
                request -> {
                    agent.launch(WorkerAgentRpc.decodeLaunch(request));
                    return EMPTY;
                });
        registry.register(
                WorkerAgentRpc.TERMINATE,
                request -> {
                    agent.terminate(WorkerAgentRpc.decodeTerminate(request));
                    return EMPTY;
                });
        registry.register(
                WorkerAgentRpc.PROCESSES,
                request -> {
                    WorkerAgentRpc.decodeProcessesRequest(request);
                    return WorkerAgentRpc.encodeProcesses(agent.processes());
                });
    }

    /**
     * Removes every method registered by {@link #register}.
     *
     * @param registry registry the handlers were registered in
     */
    public static void unregister(RpcRegistry registry) {
        registry.unregister(WorkerAgentRpc.LAUNCH);
        registry.unregister(WorkerAgentRpc.TERMINATE);
        registry.unregister(WorkerAgentRpc.PROCESSES);
    }
}
