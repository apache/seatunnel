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
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.cluster.rpc.RpcRegistry;
import org.apache.seatunnel.engine.server.EngineRpcTarget;
import org.apache.seatunnel.engine.server.diagnostic.PendingDiagnosticsCollector;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceSnapshot;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;

import lombok.extern.slf4j.Slf4j;

import java.util.Objects;

/**
 * Registers the worker resource control surface in the engine RPC registry.
 *
 * <p>The handlers resolve the coordinator or the slot service on every call, so the same
 * registration serves a node that is master, worker or both, and it follows a coordinator switch
 * without being re-registered.
 */
@Slf4j
@Experimental
public final class ResourceRpcService {

    private ResourceRpcService() {}

    /**
     * Registers the resource methods for one node.
     *
     * @param registry transport-neutral registry of the node
     * @param server server that owns the coordinator and slot service
     * @throws IllegalStateException when one of the methods is already registered
     */
    public static void register(RpcRegistry registry, EngineRpcTarget server) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(server, "server");
        registry.register(
                ResourceRpc.WORKER_HEARTBEAT,
                request -> {
                    WorkerProfile profile = ResourceRpc.decodeWorkerHeartbeatRequest(request);
                    server.getCoordinatorService().getResourceManager().heartbeat(profile);
                    return ResourceRpc.encodeEmptyResponse();
                });
        registry.register(
                ResourceRpc.SYNC_WORKER_PROFILE,
                request -> {
                    ResourceRpc.decodeEmptyRequest(request);
                    WorkerProfile profile =
                            server.getSlotService() == null
                                    ? null
                                    : server.getSlotService().getWorkerProfile();
                    return ResourceRpc.encodeWorkerProfileResponse(profile);
                });
        registry.register(
                ResourceRpc.RESET_RESOURCE,
                request -> {
                    ResourceRpc.decodeEmptyRequest(request);
                    server.getSlotService().reset();
                    return ResourceRpc.encodeEmptyResponse();
                });
        registry.register(
                ResourceRpc.REQUEST_SLOT,
                request -> {
                    ResourceRpc.RequestSlotRequest decoded =
                            ResourceRpc.decodeRequestSlotRequest(request);
                    SlotAndWorkerProfile result =
                            server.getSlotService()
                                    .requestSlot(decoded.getJobId(), decoded.getResourceProfile());
                    return ResourceRpc.encodeSlotAndWorkerProfileResponse(result);
                });
        registry.register(
                ResourceRpc.RELEASE_SLOT,
                request -> {
                    ResourceRpc.ReleaseSlotRequest decoded =
                            ResourceRpc.decodeReleaseSlotRequest(request);
                    try {
                        server.getSlotService()
                                .releaseSlot(decoded.getJobId(), decoded.getSlotProfile());
                    } catch (WrongTargetSlotException ignored) {
                        log.warn(
                                "wrong target release operation with job {} and slot profile {}, exception: {}",
                                decoded.getJobId(),
                                decoded.getSlotProfile(),
                                ExceptionUtils.getMessage(ignored));
                    }
                    return ResourceRpc.encodeWorkerProfileResponse(
                            server.getSlotService().getWorkerProfile());
                });
        registry.register(
                ResourceRpc.WORKER_RESOURCES,
                request -> {
                    ResourceRpc.decodeEmptyRequest(request);
                    WorkerResourceSnapshot snapshot =
                            PendingDiagnosticsCollector.collectWorkerResourceSnapshot(
                                    server.getCoordinatorService().getResourceManager());
                    return ResourceRpc.encodeWorkerResourceSnapshotResponse(snapshot);
                });
    }

    /**
     * Removes the resource methods from one node.
     *
     * @param registry transport-neutral registry of the node
     */
    public static void unregister(RpcRegistry registry) {
        registry.unregister(ResourceRpc.WORKER_HEARTBEAT);
        registry.unregister(ResourceRpc.SYNC_WORKER_PROFILE);
        registry.unregister(ResourceRpc.RESET_RESOURCE);
        registry.unregister(ResourceRpc.REQUEST_SLOT);
        registry.unregister(ResourceRpc.RELEASE_SLOT);
        registry.unregister(ResourceRpc.WORKER_RESOURCES);
    }
}
