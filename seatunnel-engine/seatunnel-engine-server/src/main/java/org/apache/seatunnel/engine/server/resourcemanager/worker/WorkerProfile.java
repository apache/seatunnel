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

import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.io.IOException;
import java.util.Map;

/**
 * Used to describe the status of the current Worker, including address and resource assign status
 */
@Data
public class WorkerProfile implements IdentifiedDataSerializable {

    private Address address;

    private ResourceProfile profile;

    private ResourceProfile unassignedResource;

    private boolean dynamicSlot;

    private SlotProfile[] assignedSlots;

    private SlotProfile[] unassignedSlots;

    private Map<String, String> attributes;

    private SystemLoadInfo systemLoadInfo;

    /**
     * Monotonic revision of the slot snapshot, assigned by the worker when the snapshot is built.
     *
     * <p>Snapshots travel through several independent paths (periodic heartbeat, slot request
     * response, explicit sync after release), so their arrival order at the master can differ from
     * the order in which the worker captured them. The master compares this revision with the one
     * it already has and ignores an older snapshot instead of letting it regress the cached slot
     * view. The revision is carried by {@code VersionedWorkerProfile} only for peers that support
     * the versioned protocol; it is deliberately not part of this legacy wire payload, so older
     * readers and writers keep the exact pre-existing layout.
     */
    @EqualsAndHashCode.Exclude private transient long profileVersion;

    /**
     * Identity of the worker slot-service incarnation that produced this snapshot.
     *
     * <p>A restarted worker starts a new incarnation and may reset its revision. Like {@link
     * #profileVersion}, this metadata belongs only to the versioned protocol envelope and is not
     * serialized in the legacy {@code WorkerProfile} payload.
     */
    @EqualsAndHashCode.Exclude private transient String profileIncarnation;

    /**
     * Cluster member identity (Hazelcast member UUID) that produced this snapshot.
     *
     * <p>A restarted worker gets a new member UUID while reusing the same address. A snapshot
     * captured from the retired member can then arrive after the replacement has published its own
     * snapshot. The master checks this identity against the member currently known at the address
     * before accepting a snapshot, so a delayed reply from a retired member cannot overwrite the
     * replacement's capacity view. Like {@link #profileVersion}, this metadata is carried by the
     * versioned protocol envelope and is not serialized in the legacy payload.
     */
    @EqualsAndHashCode.Exclude private transient String profileMemberUuid;

    public WorkerProfile(Address address) {
        this.address = address;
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
        this.address = address;
        this.profile = profile;
        this.unassignedResource = unassignedResource;
        this.dynamicSlot = dynamicSlot;
        this.assignedSlots = assignedSlots;
        this.unassignedSlots = unassignedSlots;
        this.attributes = attributes;
    }

    public WorkerProfile() {
        address = new Address();
    }

    @Override
    public int getFactoryId() {
        return ResourceDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ResourceDataSerializerHook.WORKER_PROFILE_TYPE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(address);
        out.writeObject(profile);
        out.writeObject(unassignedResource);
        out.writeInt(assignedSlots.length);
        for (SlotProfile assignedSlot : assignedSlots) {
            out.writeObject(assignedSlot);
        }
        out.writeInt(unassignedSlots.length);
        for (SlotProfile unassignedSlot : unassignedSlots) {
            out.writeObject(unassignedSlot);
        }
        out.writeBoolean(dynamicSlot);
        out.writeObject(attributes);
        out.writeObject(systemLoadInfo);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        address = in.readObject();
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
