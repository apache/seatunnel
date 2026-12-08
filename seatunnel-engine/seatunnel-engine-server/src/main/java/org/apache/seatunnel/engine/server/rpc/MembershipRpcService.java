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
import org.apache.seatunnel.engine.cluster.lease.WorkerRegistrationService;
import org.apache.seatunnel.engine.cluster.rpc.RpcRegistry;

import java.util.Objects;

/**
 * Registers the worker membership methods served by the coordinator.
 *
 * <p>The methods are only registered on the quorum control plane: a worker on the Hazelcast plane
 * joins as a Hazelcast member instead, so registering them there would expose a second, conflicting
 * membership path. The handlers contain no transport code, so the same registration serves the
 * in-memory dispatcher, the Hazelcast envelope and the gRPC transport.
 */
@Experimental
public final class MembershipRpcService {

    private MembershipRpcService() {}

    /**
     * Registers the membership methods.
     *
     * @param registry transport-neutral registry of the coordinator
     * @param service coordinator that owns the lease state
     * @throws IllegalStateException when a method is already registered
     */
    public static void register(RpcRegistry registry, WorkerRegistrationService service) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(service, "service");
        registry.register(
                MembershipRpc.REGISTER_WORKER,
                request -> {
                    MembershipRpc.RegisterWorkerRequest decoded =
                            MembershipRpc.decodeRegisterWorkerRequest(request);
                    return MembershipRpc.encodeRegisterWorkerResponse(
                            service.registerWorker(
                                    decoded.getWorkerId(),
                                    decoded.getProcessInstanceId(),
                                    decoded.getAddress()));
                });
        registry.register(
                MembershipRpc.WORKER_HEARTBEAT,
                request -> {
                    MembershipRpc.HeartbeatRequest decoded =
                            MembershipRpc.decodeHeartbeatRequest(request);
                    return MembershipRpc.encodeHeartbeatResponse(
                            service.heartbeat(
                                    decoded.getWorkerId(),
                                    decoded.getProcessInstanceId(),
                                    decoded.getEpoch()));
                });
    }

    /**
     * Removes the membership methods, for example when leadership moves to another coordinator.
     *
     * @param registry transport-neutral registry of the coordinator
     */
    public static void unregister(RpcRegistry registry) {
        registry.unregister(MembershipRpc.REGISTER_WORKER);
        registry.unregister(MembershipRpc.WORKER_HEARTBEAT);
    }
}
