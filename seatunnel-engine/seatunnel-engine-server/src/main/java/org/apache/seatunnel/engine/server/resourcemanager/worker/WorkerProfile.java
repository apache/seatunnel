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
import lombok.AccessLevel;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Used to describe the status of the current Worker, including address and resource assign status
 */
@Data
public class WorkerProfile implements IdentifiedDataSerializable {

    // Keep the existing wire layout. The versioned worker-only entries travel in a copy
    // of the attributes map, never in the Hazelcast member or the user's scheduling tags.
    private static final String PROCESS = "__seatunnel.process.v1.";
    private static final String AVAILABLE = PROCESS + "available";
    private static final String REASON = PROCESS + "reason";
    private static final String INSTANCE = PROCESS + "workerId";
    private static final String SEQUENCE = PROCESS + "sequence";
    private static final String SAMPLE_AGE = PROCESS + "sampleAgeMillis";
    private static final String RESERVED = PROCESS + "reserved";
    private static final String REJECTED = PROCESS + "rejected";

    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private Map<String, String> metadata;

    private Address address;

    private ResourceProfile profile;

    private ResourceProfile unassignedResource;

    private boolean dynamicSlot;

    private SlotProfile[] assignedSlots;

    private SlotProfile[] unassignedSlots;

    private Map<String, String> attributes;

    private SystemLoadInfo systemLoadInfo;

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

    public boolean supportsProcessAdmission() {
        return metadata != null && metadata.containsKey(AVAILABLE);
    }

    /** Advertise both cold-start capacity and per-job exceptions for reuse or draining. */
    public void setProcessCapacity(int free, Set<Long> jobs, Set<Long> reusable, String reason) {
        metadata = new HashMap<>();
        metadata.put(AVAILABLE, Integer.toString(free));
        if (reason != null) {
            metadata.put(REASON, reason);
        }
        for (long job : jobs) {
            metadata.put(PROCESS + job, Boolean.toString(reusable.contains(job)));
        }
    }

    /**
     * The worker will check again while reserving the slot. Old and thread-mode profiles continue
     * through the existing slot selection logic.
     */
    public boolean accepts(long jobId) {
        if (!supportsProcessAdmission()) {
            return true;
        }
        String local = metadata.get(PROCESS + jobId);
        return local != null ? Boolean.parseBoolean(local) : !"0".equals(metadata.get(AVAILABLE));
    }

    public void recordProcessUsage(
            int reserved, long rejected, String member, long sequence, long age) {
        recordSnapshot(member, sequence);
        if (age >= 0) {
            metadata.put(SAMPLE_AGE, Long.toString(age));
        }
        metadata.put(RESERVED, Integer.toString(reserved));
        metadata.put(REJECTED, Long.toString(rejected));
    }

    /** All slot mutations and periodic heartbeats share one sequence per Worker incarnation. */
    public void recordSnapshot(String member, long sequence) {
        if (metadata == null) {
            metadata = new HashMap<>();
        }
        metadata.put(INSTANCE, member);
        metadata.put(SEQUENCE, Long.toString(sequence));
    }

    public boolean hasSnapshotIdentity() {
        return metadata != null && metadata.containsKey(INSTANCE);
    }

    public boolean isSnapshotOf(UUID memberId) {
        return metadata != null
                && memberId != null
                && memberId.toString().equals(metadata.get(INSTANCE));
    }

    /** Sequence numbers are comparable only within the same worker incarnation. */
    public boolean isNewerSnapshotThan(WorkerProfile other) {
        return metadata != null
                && other.metadata != null
                && metadata.containsKey(INSTANCE)
                && metadata.get(INSTANCE).equals(other.metadata.get(INSTANCE))
                && Long.parseLong(metadata.get(SEQUENCE))
                        > Long.parseLong(other.metadata.get(SEQUENCE));
    }

    /** Export only worker totals. The per-job reuse set stays private to resource selection. */
    public Map<String, String> processSummary() {
        if (!supportsProcessAdmission()) {
            return null;
        }
        Map<String, String> result = new HashMap<>();
        for (String key :
                new String[] {
                    AVAILABLE, RESERVED, REJECTED, REASON, INSTANCE, SEQUENCE, SAMPLE_AGE
                }) {
            if (metadata.containsKey(key)) {
                result.put(key.substring(PROCESS.length()), metadata.get(key));
            }
        }
        return result;
    }

    public String processRejection() {
        return !supportsProcessAdmission()
                ? null
                : metadata.getOrDefault(REASON, "local process cannot accept more slots");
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
        if (metadata == null) {
            out.writeObject(attributes);
        } else {
            Map<String, String> wire = new HashMap<>();
            if (attributes != null) {
                wire.putAll(attributes);
            }
            wire.putAll(metadata);
            out.writeObject(wire);
        }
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
        metadata = null;
        if (attributes != null
                && (attributes.containsKey(AVAILABLE)
                        || (attributes.containsKey(INSTANCE)
                                && attributes.containsKey(SEQUENCE)))) {
            boolean process = attributes.containsKey(AVAILABLE);
            metadata = new HashMap<>();
            attributes = new HashMap<>(attributes);
            attributes
                    .entrySet()
                    .removeIf(
                            entry -> {
                                String key = entry.getKey();
                                if (INSTANCE.equals(key)
                                        || SEQUENCE.equals(key)
                                        || (process && key.startsWith(PROCESS))) {
                                    metadata.put(entry.getKey(), entry.getValue());
                                    return true;
                                }
                                return false;
                            });
        }
        systemLoadInfo = in.readObject();
    }
}
