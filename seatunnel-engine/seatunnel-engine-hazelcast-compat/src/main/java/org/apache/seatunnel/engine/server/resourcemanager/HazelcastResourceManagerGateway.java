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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterMembership;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.rpc.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ResetResourceOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.WorkerHeartbeatOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;
import org.apache.seatunnel.engine.server.service.slot.SlotAllocationResult;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;

import static org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints.toAddress;
import static org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints.toEndpoint;

/** Maps scheduling calls to their existing 3.1.0 operation types and request/response payloads. */
public final class HazelcastResourceManagerGateway extends HazelcastClusterMembership
        implements ResourceManagerGateway {
    /** Sends a released resource-manager operation to a particular cluster member. */
    @FunctionalInterface
    interface Sender {
        /**
         * Returns the member's reply as a future. Invocation and remote failures are reported to
         * the gateway caller.
         */
        <T> CompletableFuture<T> send(Operation operation, Address destination);
    }

    private final Sender sender;
    private final NodeEngine node;

    HazelcastResourceManagerGateway(NodeEngine node, Sender sender) {
        super(node);
        this.sender = sender;
        this.node = node;
    }

    /** @param node already-running member used for worker resource RPCs */
    public HazelcastResourceManagerGateway(NodeEngine node) {
        this(
                node,
                new Sender() {
                    @Override
                    public <T> CompletableFuture<T> send(Operation operation, Address destination) {
                        return new CompletableFuture<>(
                                NodeEngineUtil.sendOperationToMemberNode(
                                        node, operation, destination));
                    }
                });
    }

    @Override
    public MemberEndpoint coordinatorEndpoint() {
        Address address = NodeEngineUtil.coordinatorAddress(node);
        return address == null ? null : toEndpoint(address);
    }

    static ResourceManagerGateway forNode(NodeEngine node) {
        EngineMember member = node.getService(EngineMember.SERVICE_NAME);
        if (member != null) {
            if (member.getMemberGateways() != null) {
                return member.getMemberGateways().resourceManagerGateway();
            }
            if (!member.getSeaTunnelConfig().getEngineConfig().usesNativeMemberServices()) {
                throw new IllegalStateException("Independent member RPC services are unavailable");
            }
        }
        return new HazelcastResourceManagerGateway(node);
    }

    @Override
    public CompletableFuture<Void> heartbeat(WorkerResources worker) {
        return new CompletableFuture<>(
                NodeEngineUtil.sendOperationToMasterNode(
                        node, new WorkerHeartbeatOperation(WorkerProfile.forWire(worker))));
    }

    @Override
    public CompletableFuture<WorkerResources> syncWorker(MemberEndpoint endpoint) {
        return sender.send(new SyncWorkerProfileOperation(), toAddress(endpoint));
    }

    @Override
    public CompletableFuture<Void> resetWorker(WorkerResources worker) {
        return sender.send(new ResetResourceOperation(), toAddress(worker.endpoint()));
    }

    @Override
    public CompletableFuture<SlotAllocationResult> requestSlot(
            long jobId, ResourceProfile resource, WorkerResources worker) {
        return sender.send(new RequestSlotOperation(jobId, resource), toAddress(worker.endpoint()));
    }

    @Override
    public CompletableFuture<WorkerResources> releaseSlot(long jobId, SlotAllocation slot) {
        return sender.send(
                new ReleaseSlotOperation(jobId, SlotProfile.forWire(slot)),
                toAddress(slot.workerEndpoint()));
    }
}
