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
import com.hazelcast.cluster.Member;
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
import java.util.function.Function;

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
    private Map<String, String> admission;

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

    /** True when the worker grants job-scoped JVM capacity alongside its slots. */
    public boolean isProcessWorker() {
        return admission != null;
    }

    /** Member identity advertised by a worker that reserves process capacity. */
    public String processWorkerId() {
        return admission == null ? null : admission.get(INSTANCE);
    }

    /**
     * Identifies the worker instance that accepts master-tracked slot requests. A new member at the
     * same address must advertise a different identity.
     *
     * @return the member ID, or null when the worker assigns its own allocation sequences
     */
    public String slotRequestMemberId() {
        return processWorkerId();
    }

    /** Records capacity without a global refusal reason. */
    public void setProcessCapacity(int free, Set<Long> jobs, Set<Long> reusable) {
        setProcessCapacity(free, jobs, reusable, null);
    }

    /** Advertise both cold-start capacity and per-job exceptions for reuse or draining. */
    public void setProcessCapacity(int free, Set<Long> jobs, Set<Long> reusable, String reason) {
        admission = new HashMap<>();
        admission.put(AVAILABLE, Integer.toString(free));
        if (reason != null) {
            admission.put(REASON, reason);
        }
        for (long job : jobs) {
            admission.put(PROCESS + job, Boolean.toString(reusable.contains(job)));
        }
    }

    /**
     * The worker will check again while reserving the slot. Old and thread-mode profiles continue
     * through the existing slot selection logic.
     */
    public boolean accepts(long jobId) {
        if (admission == null) {
            return true;
        }
        String local = admission.get(PROCESS + jobId);
        return local != null ? Boolean.parseBoolean(local) : !"0".equals(admission.get(AVAILABLE));
    }

    public void recordProcessUsage(
            int reserved, long rejected, String member, long sequence, long age) {
        admission.put(INSTANCE, member);
        admission.put(SEQUENCE, Long.toString(sequence));
        if (age >= 0) {
            admission.put(SAMPLE_AGE, Long.toString(age));
        }
        admission.put(RESERVED, Integer.toString(reserved));
        admission.put(REJECTED, Long.toString(rejected));
    }

    /**
     * Rejects a reply from a departed member or an earlier sample of the same member. Legacy
     * profiles retain address-based registration and need no cluster lookup. A thread worker can
     * replace a process worker at the same address once the member identity changes.
     *
     * @param current last accepted profile at this address, if any
     * @param lookup resolves the live member at the time of the registry update
     */
    public boolean isStale(WorkerProfile current, Function<Address, Member> lookup) {
        if (admission == null && (current == null || current.admission == null)) {
            return false;
        }
        Member live = lookup.apply(address);
        if (live == null) {
            return true;
        }
        String memberId = live.getUuid().toString();
        if (admission == null) {
            return memberId.equals(current.admission.get(INSTANCE));
        }
        if (!memberId.equals(admission.get(INSTANCE))) {
            return true;
        }
        return current != null
                && current.admission != null
                && memberId.equals(current.admission.get(INSTANCE))
                && Long.parseLong(admission.get(SEQUENCE))
                        < Long.parseLong(current.admission.get(SEQUENCE));
    }

    /** Export only worker totals. The per-job reuse set stays private to resource selection. */
    public Map<String, String> processSummary() {
        if (admission == null) {
            return null;
        }
        Map<String, String> result = new HashMap<>();
        for (String key :
                new String[] {
                    AVAILABLE, RESERVED, REJECTED, REASON, INSTANCE, SEQUENCE, SAMPLE_AGE
                }) {
            if (admission.containsKey(key)) {
                result.put(key.substring(PROCESS.length()), admission.get(key));
            }
        }
        return result;
    }

    public String processRejection() {
        return admission == null
                ? null
                : admission.getOrDefault(REASON, "local process cannot accept more slots");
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
        if (admission == null) {
            out.writeObject(attributes);
        } else {
            Map<String, String> wire = new HashMap<>();
            if (attributes != null) {
                wire.putAll(attributes);
            }
            wire.putAll(admission);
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
        admission = null;
        if (attributes != null && attributes.containsKey(AVAILABLE)) {
            admission = new HashMap<>();
            attributes = new HashMap<>(attributes);
            attributes
                    .entrySet()
                    .removeIf(
                            entry -> {
                                if (entry.getKey().startsWith(PROCESS)) {
                                    admission.put(entry.getKey(), entry.getValue());
                                    return true;
                                }
                                return false;
                            });
        }
        systemLoadInfo = in.readObject();
    }
}
