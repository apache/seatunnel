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

import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotRatioStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SystemLoadStrategy;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberMap;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import com.hazelcast.cluster.Address;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import java.util.concurrent.ConcurrentMap;

/** SeaTunnel 3.1 worker registry and overridable operation sender for Hazelcast deployments. */
public abstract class AbstractResourceManager extends WorkerResourceScheduler<WorkerProfile> implements ResourceManager {
    public final ConcurrentMap<Address, WorkerProfile> registerWorker = new HazelcastMemberMap<>(workers);
    protected final NodeEngine nodeEngine;

    public AbstractResourceManager(NodeEngine nodeEngine, EngineConfig engineConfig) {
        this(nodeEngine, engineConfig, new LegacySender());
    }

    private AbstractResourceManager(NodeEngine nodeEngine, EngineConfig config, LegacySender sender) {
        this(nodeEngine, config, new HazelcastResourceManagerGateway(nodeEngine, sender));
        sender.owner = this;
    }

    protected AbstractResourceManager(NodeEngine nodeEngine, EngineConfig config, ResourceManagerGateway gateway) {
        super(config, gateway, createLegacyAllocationStrategy(config), WorkerProfile::forWire);
        this.nodeEngine = nodeEngine;
    }

    private static SlotAllocationStrategy createLegacyAllocationStrategy(EngineConfig config) {
        switch (config.getSlotServiceConfig().getAllocateStrategy()) {
            case SYSTEM_LOAD:
                return new SystemLoadStrategy();
            case SLOT_RATIO:
                return new SlotRatioStrategy();
            case RANDOM:
            default:
                return new org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy();
        }
    }

    /** Returns the configured policy under its 3.1 scheduling interface. */
    public SlotAllocationStrategy getSlotAllocationStrategy() {
        return (SlotAllocationStrategy) super.getWorkerSelection();
    }
    @Override public ConcurrentMap<org.apache.seatunnel.engine.cluster.MemberEndpoint,WorkerProfile> registeredWorkerEndpoints() { return workers; }
    @Override public java.util.Map<org.apache.seatunnel.engine.cluster.MemberEndpoint, WorkerProfile> snapshotRegisteredWorkers() { return new java.util.HashMap<>(workers); }
    @Override public CompletableFuture<org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile> applyResource(long job, org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile resource, java.util.Map<String,String> tags) {
        return super.requestSlot(job,resource,tags).thenApply(org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile::forWire);
    }
    @Override public CompletableFuture<java.util.List<org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile>> applyResources(long job, java.util.List<org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile> resources, java.util.Map<String,String> tags) {
        return super.requestSlots(job,resources,tags).thenApply(slots -> slots.stream().map(org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile::forWire).collect(java.util.stream.Collectors.toList()));
    }
    @Override public CompletableFuture<Void> releaseResource(long job, org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile slot) { return super.releaseSlot(job,slot); }
    @Override public CompletableFuture<Void> releaseSlot(long job, org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation slot) { return releaseResource(job, org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile.forWire(slot)); }
    @Override public CompletableFuture<Void> releaseResources(long job, java.util.List<org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile> slots) { return super.releaseSlots(job,slots); }
    @Override public boolean slotActiveCheck(org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile slot) { return super.isCurrentAllocation(slot); }
    @Override public void heartbeat(WorkerProfile worker) { super.registerWorker(worker); }
    @Override public void registerWorker(org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources worker) { heartbeat(WorkerProfile.forWire(worker)); }
    @Override public java.util.List<org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile> getAssignedSlots(java.util.Map<String,String> tags) {
        return assignedSlots(tags).stream().map(org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile::forWire).collect(java.util.stream.Collectors.toList());
    }
    @Override public java.util.List<org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile> getUnassignedSlots(java.util.Map<String,String> tags) {
        return unassignedSlots(tags).stream().map(org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile::forWire).collect(java.util.stream.Collectors.toList());
    }
    @Override
    public ConcurrentMap<Address, WorkerProfile> getRegisterWorker() {
        return registerWorker;
    }

    @Override
    public void memberRemoved(MembershipServiceEvent event) {
        memberRemoved(HazelcastMemberEndpoints.toEndpoint(event.getMember().getAddress()));
    }

    protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
        return new CompletableFuture<>(NodeEngineUtil.sendOperationToMemberNode(nodeEngine, operation, address));
    }

    private static final class LegacySender implements HazelcastResourceManagerGateway.Sender {
        private AbstractResourceManager owner;
        @Override
        public <E> CompletableFuture<E> send(Operation operation, Address address) {
            return owner.sendToMember(operation, address);
        }
    }
}
