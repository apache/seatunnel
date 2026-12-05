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

package org.apache.seatunnel.engine.server.resourcemanager.worker;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterMembership;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.serializable.LegacyResourceTypeIds;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.util.Arrays;
import java.util.Map;

/**
 * Used to describe the status of the current Worker, including address and resource assign status
 */
public class WorkerProfile extends WorkerResources implements IdentifiedDataSerializable {

    private Address address;

    public WorkerProfile(Address address) {
        setAddress(address);
        this.unassignedResource = new ResourceProfile();
    }

    public WorkerProfile(
            Address address,
            ResourceProfile profile,
            ResourceProfile unassignedResource,
            boolean dynamicSlot,
            SlotProfile[] assignedSlots,
            SlotProfile[] unassignedSlots,
            Map<String, String> attributes) {
        setAddress(address);
        this.profile = profile;
        this.unassignedResource = unassignedResource;
        this.dynamicSlot = dynamicSlot;
        this.assignedSlots = assignedSlots;
        this.unassignedSlots = unassignedSlots;
        this.attributes = attributes;
    }

    public WorkerProfile() {
        setAddress(new Address());
    }

    /** Converts only at the 3.1 worker heartbeat/slot-response boundary. */
    public static WorkerProfile forWire(WorkerResources resources) {
        if (resources == null || resources instanceof WorkerProfile) {
            return (WorkerProfile) resources;
        }
        WorkerProfile wire =
                new WorkerProfile(
                        HazelcastClusterMembership.address(resources.endpoint()),
                        resources.getProfile(),
                        resources.getUnassignedResource(),
                        resources.isDynamicSlot(),
                        wireSlots(resources.getAssignedSlots()),
                        wireSlots(resources.getUnassignedSlots()),
                        resources.getAttributes());
        wire.setSystemLoadInfo(resources.getSystemLoadInfo());
        return wire;
    }

    private static SlotProfile[] wireSlots(SlotAllocation[] slots) {
        return slots == null
                ? null
                : Arrays.stream(slots).map(SlotProfile::forWire).toArray(SlotProfile[]::new);
    }

    public Address getAddress() {
        return address;
    }

    public void setAddress(Address address) {
        this.address = address;
        setEndpoint(endpoint());
    }

    @Override
    public MemberEndpoint endpoint() {
        return address == null || address.getHost() == null
                ? null
                : HazelcastClusterMembership.endpoint(address);
    }

    @Override
    public SlotProfile[] getAssignedSlots() {
        return (SlotProfile[]) super.getAssignedSlots();
    }

    @Override
    public void setAssignedSlots(SlotAllocation[] slots) {
        super.setAssignedSlots(wireSlots(slots));
    }

    public void setAssignedSlots(SlotProfile[] slots) {
        super.setAssignedSlots(slots);
    }

    @Override
    public SlotProfile[] getUnassignedSlots() {
        return (SlotProfile[]) super.getUnassignedSlots();
    }

    @Override
    public void setUnassignedSlots(SlotAllocation[] slots) {
        super.setUnassignedSlots(wireSlots(slots));
    }

    public void setUnassignedSlots(SlotProfile[] slots) {
        super.setUnassignedSlots(slots);
    }

    @Override
    public int getFactoryId() {
        return LegacyResourceTypeIds.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return LegacyResourceTypeIds.WORKER_PROFILE_TYPE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(address);
        out.writeObject(profile);
        out.writeObject(unassignedResource);
        out.writeInt(assignedSlots.length);
        for (SlotAllocation assignedSlot : assignedSlots) {
            out.writeObject(assignedSlot);
        }
        out.writeInt(unassignedSlots.length);
        for (SlotAllocation unassignedSlot : unassignedSlots) {
            out.writeObject(unassignedSlot);
        }
        out.writeBoolean(dynamicSlot);
        out.writeObject(attributes);
        out.writeObject(systemLoadInfo);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        setAddress(in.readObject());
        profile = in.readObject();
        unassignedResource = in.readObject();
        int assignedSlotsLength = in.readInt();
        assignedSlots = new SlotProfile[assignedSlotsLength];
        for (int i = 0; i < assignedSlots.length; i++) {
            assignedSlots[i] = in.readObject();
        }
        int unassignedSlotsLength = in.readInt();
        unassignedSlots = new SlotProfile[unassignedSlotsLength];
        for (int i = 0; i < unassignedSlots.length; i++) {
            unassignedSlots[i] = in.readObject();
        }
        dynamicSlot = in.readBoolean();
        attributes = in.readObject();
        systemLoadInfo = in.readObject();
    }
}
