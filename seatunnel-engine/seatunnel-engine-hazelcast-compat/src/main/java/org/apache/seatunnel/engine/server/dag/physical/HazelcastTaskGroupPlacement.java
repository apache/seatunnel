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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoresAccess;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.rpc.hazelcast.HazelcastTaskGroupQueries;
import org.apache.seatunnel.engine.server.task.TaskGroupDeployment;
import org.apache.seatunnel.engine.server.task.operation.CancelTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.DeployTaskOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.spi.impl.NodeEngine;

import java.util.Map;
import java.util.concurrent.ExecutionException;

/** Uses the original slot mapping and operations when scheduling on a Hazelcast member. */
class HazelcastTaskGroupPlacement implements TaskGroupPlacement {
    private final NodeEngine member;

    HazelcastTaskGroupPlacement(NodeEngine member) {
        this.member = member;
    }

    @Override
    public MemberEndpoint owner(TaskGroupLocation location) {
        Map<TaskGroupLocation, ? extends SlotAllocation> slots =
                EngineStateStoresAccess.fromNodeEngine(member)
                        .slotProfileStateStore()
                        .get(location.getPipelineLocation());
        SlotAllocation slot = slots == null ? null : slots.get(location);
        return slot == null ? null : slot.workerEndpoint();
    }

    @Override
    public boolean isMember(MemberEndpoint endpoint) {
        return member.getClusterService().getMember(HazelcastMemberEndpoints.toAddress(endpoint))
                != null;
    }

    @Override
    public boolean isLocal(SlotAllocation slot) {
        return HazelcastMemberEndpoints.toAddress(slot.workerEndpoint())
                .equals(member.getThisAddress());
    }

    @Override
    public boolean isExecuting(MemberEndpoint endpoint, TaskGroupLocation location)
            throws InterruptedException, ExecutionException {
        return HazelcastTaskGroupQueries.isExecuting(
                member, HazelcastMemberEndpoints.toAddress(endpoint), location);
    }

    @Override
    public DeploymentPayloadCodec payloadCodec() {
        return server().getMemberBindings().payloadCodec();
    }

    private EngineMember server() {
        return member.getService(EngineMember.SERVICE_NAME);
    }

    @Override
    public TaskDeployState deployLocal(SlotAllocation slot, TaskGroupDeployment deployment) {
        return server().getSlotService()
                .getSlotContext(SlotProfile.forWire(slot))
                .getTaskExecutionService()
                .deployTask(deployment, payloadCodec());
    }

    @Override
    public TaskDeployState deployRemote(SlotAllocation slot, TaskGroupDeployment deployment)
            throws InterruptedException, ExecutionException {
        SlotProfile wireSlot = SlotProfile.forWire(slot);
        DeployTaskOperation operation =
                new DeployTaskOperation(
                        wireSlot,
                        HazelcastDeploymentPayloadCodec.data(payloadCodec().encode(deployment)));
        return NodeEngineUtil.<TaskDeployState>sendOperationToMemberNode(
                        member, operation, wireSlot.getWorker())
                .get();
    }

    @Override
    public void cancel(MemberEndpoint endpoint, TaskGroupLocation location)
            throws InterruptedException, ExecutionException {
        member.getOperationService()
                .createInvocationBuilder(
                        Constant.SEATUNNEL_SERVICE_NAME,
                        new CancelTaskOperation(location),
                        HazelcastMemberEndpoints.toAddress(endpoint))
                .invoke()
                .get();
    }
}
