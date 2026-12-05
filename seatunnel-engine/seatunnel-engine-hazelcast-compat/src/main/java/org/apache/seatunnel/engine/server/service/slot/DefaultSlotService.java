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

package org.apache.seatunnel.engine.server.service.slot;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.cluster.hazelcast.MemberRpcCapabilities;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.WorkerTaskExecutor;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.WorkerHeartbeatOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

/** Connects the worker's slot inventory to the SeaTunnel 3.1 Hazelcast membership and messages. */
public class DefaultSlotService extends WorkerSlotService implements SlotService {
    private final NodeEngineImpl node;
    private final ResourceManagerGateway resources;

    public DefaultSlotService(
            NodeEngineImpl node, TaskExecutionService tasks, SlotServiceConfig config) {
        this(node, tasks, config, null);
    }

    public DefaultSlotService(
            NodeEngineImpl node,
            WorkerTaskExecutor tasks,
            SlotServiceConfig config,
            ResourceManagerGateway resources) {
        super(
                "hz." + node.getHazelcastInstance().getName() + ".seaTunnel.slotService.thread",
                tasks,
                config);
        this.node = node;
        this.resources = resources;
    }

    @Override
    protected MemberEndpoint localEndpoint() {
        return HazelcastMemberEndpoints.toEndpoint(node.getThisAddress());
    }

    @Override
    protected SlotProfile newSlot(int slotId, ResourceProfile capacity, String sequence) {
        return new SlotProfile(node.getThisAddress(), slotId, capacity, sequence);
    }

    @Override
    protected WorkerProfile newWorkerProfile() {
        WorkerProfile profile = new WorkerProfile(node.getThisAddress());
        profile.setAttributes(
                MemberRpcCapabilities.slotTags(node.getLocalMember().getAttributes()));
        return profile;
    }

    @Override
    protected void reportHeartbeat(WorkerResources worker) {
        if (resources == null) {
            sendToMaster(new WorkerHeartbeatOperation(WorkerProfile.forWire(worker))).join();
        } else {
            resources.heartbeat(worker).join();
        }
    }

    @Override
    public SlotAndWorkerProfile requestSlot(long jobId, ResourceProfile requested) {
        return SlotAndWorkerProfile.forWire(super.requestSlot(jobId, requested));
    }

    @Override
    public WorkerProfile getWorkerProfile() {
        return WorkerProfile.forWire(super.getWorkerProfile());
    }

    @Override
    public SlotContext getSlotContext(SlotProfile allocation) {
        return super.getSlotContext(allocation);
    }

    @Override
    public void releaseSlot(long jobId, SlotProfile allocation) {
        super.releaseSlot(jobId, allocation);
    }

    public <E> InvocationFuture<E> sendToMaster(Operation operation) {
        return NodeEngineUtil.sendOperationToMasterNode(node, operation);
    }
}
