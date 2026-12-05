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
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberMap;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotRatioStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SystemLoadStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

/**
 * SeaTunnel 3.1 worker registry and overridable operation sender for Hazelcast deployments.
 *
 * <p>Engine slot requests dispatch to the 3.1 allocation and release methods so existing resource
 * managers can override them. Their default implementations use the engine scheduler.
 */
public abstract class AbstractResourceManager extends WorkerResourceScheduler<WorkerProfile>
        implements ResourceManager {
    public final ConcurrentMap<Address, WorkerProfile> registerWorker =
            new HazelcastMemberMap<>(workers);
    protected final NodeEngine nodeEngine;

    public AbstractResourceManager(NodeEngine nodeEngine, EngineConfig engineConfig) {
        this(nodeEngine, engineConfig, new LegacySender());
    }

    private AbstractResourceManager(
            NodeEngine nodeEngine, EngineConfig config, LegacySender sender) {
        this(nodeEngine, config, new HazelcastResourceManagerGateway(nodeEngine, sender));
        sender.owner = this;
    }

    protected AbstractResourceManager(
            NodeEngine nodeEngine, EngineConfig config, ResourceManagerGateway gateway) {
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
                return new RandomStrategy();
        }
    }

    /** Returns the configured policy under its 3.1 scheduling interface. */
    public SlotAllocationStrategy getSlotAllocationStrategy() {
        return (SlotAllocationStrategy) super.getWorkerSelection();
    }

    @Override
    public ConcurrentMap<MemberEndpoint, WorkerProfile> registeredWorkerEndpoints() {
        return workers;
    }

    @Override
    public Map<MemberEndpoint, WorkerProfile> snapshotRegisteredWorkers() {
        return new HashMap<>(workers);
    }

    @Override
    public CompletableFuture<SlotProfile> applyResource(
            long job, ResourceProfile resource, Map<String, String> tags) {
        return super.requestSlot(job, resource, tags).thenApply(SlotProfile::forWire);
    }

    @Override
    public CompletableFuture<SlotAllocation> requestSlot(
            long job, ResourceProfile resource, Map<String, String> tags) {
        return ResourceManager.super.requestSlot(job, resource, tags);
    }

    @Override
    public CompletableFuture<List<SlotProfile>> applyResources(
            long job, List<ResourceProfile> resources, Map<String, String> tags) {
        return super.requestSlots(job, resources, tags)
                .thenApply(
                        slots ->
                                slots.stream()
                                        .map(SlotProfile::forWire)
                                        .collect(Collectors.toList()));
    }

    @Override
    public CompletableFuture<List<SlotAllocation>> requestSlots(
            long job, List<ResourceProfile> resources, Map<String, String> tags) {
        return ResourceManager.super.requestSlots(job, resources, tags);
    }

    @Override
    public CompletableFuture<Void> releaseResource(long job, SlotProfile slot) {
        return super.releaseSlot(job, slot);
    }

    @Override
    public CompletableFuture<Void> releaseSlot(long job, SlotAllocation slot) {
        return releaseResource(job, SlotProfile.forWire(slot));
    }

    @Override
    public CompletableFuture<Void> releaseResources(long job, List<SlotProfile> slots) {
        return super.releaseSlots(job, slots);
    }

    @Override
    public CompletableFuture<Void> releaseSlots(long job, List<? extends SlotAllocation> slots) {
        return ResourceManager.super.releaseSlots(job, slots);
    }

    @Override
    public boolean slotActiveCheck(SlotProfile slot) {
        return super.isCurrentAllocation(slot);
    }

    @Override
    public boolean isCurrentAllocation(SlotAllocation slot) {
        return ResourceManager.super.isCurrentAllocation(slot);
    }

    @Override
    public void heartbeat(WorkerProfile worker) {
        super.registerWorker(worker);
    }

    @Override
    public void registerWorker(WorkerResources worker) {
        heartbeat(WorkerProfile.forWire(worker));
    }

    @Override
    public List<SlotProfile> getAssignedSlots(Map<String, String> tags) {
        return super.assignedSlots(tags).stream()
                .map(SlotProfile::forWire)
                .collect(Collectors.toList());
    }

    @Override
    public List<SlotProfile> getUnassignedSlots(Map<String, String> tags) {
        return super.unassignedSlots(tags).stream()
                .map(SlotProfile::forWire)
                .collect(Collectors.toList());
    }

    @Override
    public List<SlotAllocation> assignedSlots(Map<String, String> tags) {
        return new ArrayList<>(getAssignedSlots(tags));
    }

    @Override
    public List<SlotAllocation> unassignedSlots(Map<String, String> tags) {
        return new ArrayList<>(getUnassignedSlots(tags));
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
        return new CompletableFuture<>(
                NodeEngineUtil.sendOperationToMemberNode(nodeEngine, operation, address));
    }

    private static final class LegacySender implements HazelcastResourceManagerGateway.Sender {
        private AbstractResourceManager owner;

        @Override
        public <E> CompletableFuture<E> send(Operation operation, Address address) {
            return owner.sendToMember(operation, address);
        }
    }
}
