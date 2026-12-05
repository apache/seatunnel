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

package org.apache.seatunnel.engine.server.resourcemanager.resource;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterMembership;
import org.apache.seatunnel.engine.server.serializable.LegacyResourceTypeIds;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.Getter;

import java.io.IOException;

/** Describes a slot's resources, owner, and identity for its current allocation. */
public class SlotProfile extends SlotAllocation implements IdentifiedDataSerializable {

    // The file MapStore also persists this type with Protostuff's field-ordered schema.
    // Keep these six fields in their 3.1.0 order, independently of the member RPC codec.
    private Address worker;
    @Getter private int slotID;
    @Getter private long ownerJobID;
    @Getter private volatile boolean assigned;
    @Getter private ResourceProfile resourceProfile;
    @Getter private String sequence;

    public SlotProfile() {
        worker = new Address();
    }

    public SlotProfile(
            Address worker, int slotID, ResourceProfile resourceProfile, String sequence) {
        this.slotID = slotID;
        this.resourceProfile = resourceProfile;
        this.sequence = sequence;
        this.worker = worker;
    }

    /** Encodes a runtime allocation with the original 3.1 field order and resource type. */
    public static SlotProfile forWire(SlotAllocation allocation) {
        if (allocation == null || allocation instanceof SlotProfile) {
            return (SlotProfile) allocation;
        }
        SlotProfile wire =
                new SlotProfile(
                        HazelcastClusterMembership.address(allocation.workerEndpoint()),
                        allocation.getSlotID(),
                        allocation.getResourceProfile(),
                        allocation.getSequence());
        wire.ownerJobID = allocation.getOwnerJobID();
        wire.assigned = allocation.isAssigned();
        return wire;
    }

    public Address getWorker() {
        return worker;
    }

    @Override
    public MemberEndpoint workerEndpoint() {
        return endpoint(worker);
    }

    @Override
    protected void setAssignment(long owner, String sequence, boolean assigned) {
        this.ownerJobID = owner;
        this.sequence = sequence;
        this.assigned = assigned;
    }

    private static MemberEndpoint endpoint(Address address) {
        return address == null || address.getHost() == null
                ? null
                : HazelcastClusterMembership.endpoint(address);
    }

    @Override
    public int getFactoryId() {
        return LegacyResourceTypeIds.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return LegacyResourceTypeIds.SLOT_PROFILE_TYPE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(worker);
        out.writeInt(slotID);
        out.writeLong(ownerJobID);
        out.writeBoolean(assigned);
        out.writeObject(resourceProfile);
        out.writeString(sequence);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        worker = in.readObject();
        slotID = in.readInt();
        ownerJobID = in.readLong();
        assigned = in.readBoolean();
        resourceProfile = in.readObject();
        sequence = in.readString();
    }
}
