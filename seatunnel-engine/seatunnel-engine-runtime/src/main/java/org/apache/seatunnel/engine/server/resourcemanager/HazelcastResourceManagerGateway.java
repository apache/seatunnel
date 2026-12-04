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
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ResetResourceOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;

/** Maps scheduling calls to their existing 3.1.0 operation types and request/response payloads. */
final class HazelcastResourceManagerGateway extends HazelcastClusterMembership
        implements ResourceManagerGateway {
    @FunctionalInterface
    interface Sender {
        <T> CompletableFuture<T> send(Operation operation, Address destination);
    }

    private final Sender sender;

    HazelcastResourceManagerGateway(NodeEngine node, Sender sender) {
        super(node);
        this.sender = sender;
    }

    static ResourceManagerGateway forNode(NodeEngine node) {
        return new HazelcastResourceManagerGateway(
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
    public CompletableFuture<WorkerProfile> syncWorker(MemberEndpoint endpoint) {
        return sender.send(
                new SyncWorkerProfileOperation(),
                Address.createUnresolvedAddress(endpoint.getHost(), endpoint.getPort()));
    }

    @Override
    public CompletableFuture<Void> resetWorker(WorkerProfile worker) {
        return sender.send(new ResetResourceOperation(), worker.getAddress());
    }

    @Override
    public CompletableFuture<SlotAndWorkerProfile> requestSlot(
            long jobId, ResourceProfile resource, WorkerProfile worker) {
        return sender.send(new RequestSlotOperation(jobId, resource), worker.getAddress());
    }

    @Override
    public CompletableFuture<WorkerProfile> releaseSlot(long jobId, SlotProfile slot) {
        return sender.send(new ReleaseSlotOperation(jobId, slot), slot.getWorker());
    }
}
