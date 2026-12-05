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

package org.apache.seatunnel.engine.protocol;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ProtocolException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Version-one records for scheduling, worker inventories and connector caches. Optional values use
 * a presence byte. Slots carry the owning job and the allocation sequence so a delayed release
 * cannot free a later assignment of the same slot.
 */
public final class SchedulingProtocol {
    public static final int MAGIC = 0x5a524553;

    private SchedulingProtocol() {}

    /** Stable identifiers for scheduling requests and their corresponding replies. */
    public enum Command {
        HEARTBEAT(1),
        SYNC(2),
        RESET(3),
        RESERVE(4),
        RELEASE(5),
        DEPLOY(6),
        CANCEL(7),
        CLEAR(8),
        IS_EXECUTING(9),
        INSTALL_JAR(10),
        DELETE_JAR(11);

        private final int id;

        Command(int id) {
            this.id = id;
        }

        public int id() {
            return id;
        }

        public static Command fromId(int id) throws ProtocolException {
            for (Command op : values()) {
                if (op.id == id) {
                    return op;
                }
            }
            throw new ProtocolException("Unknown scheduling RPC " + id);
        }
    }

    public static void writeGroup(DataOutputStream out, TaskGroupLocation value)
            throws IOException {
        out.writeLong(value.getJobId());
        out.writeInt(value.getPipelineId());
        out.writeLong(value.getTaskGroupId());
    }

    public static TaskGroupLocation readGroup(DataInputStream in) throws IOException {
        return new TaskGroupLocation(in.readLong(), in.readInt(), in.readLong());
    }

    public static void writeResource(DataOutputStream out, ResourceProfile value)
            throws IOException {
        out.writeInt(value.getCpu().getCore());
        out.writeLong(value.getHeapMemory().getBytes());
    }

    public static ResourceProfile readResource(DataInputStream in) throws IOException {
        return new ResourceProfile(CPU.of(in.readInt()), Memory.of(in.readLong()));
    }

    private static void writeEndpoint(DataOutputStream out, MemberEndpoint endpoint)
            throws IOException {
        out.writeUTF(endpoint.getHost());
        out.writeInt(endpoint.getPort());
    }

    private static MemberEndpoint readEndpoint(DataInputStream in) throws IOException {
        String host = in.readUTF();
        int port = in.readInt();
        if (host.isEmpty() || port < 1 || port > 65535) {
            throw new ProtocolException("Invalid advertised worker endpoint");
        }
        return new MemberEndpoint(host, port);
    }

    public static void writeSlot(DataOutputStream out, SlotAllocation slot) throws IOException {
        out.writeBoolean(slot != null);
        if (slot == null) {
            return;
        }
        writeEndpoint(out, slot.workerEndpoint());
        out.writeInt(slot.getSlotID());
        writeResource(out, slot.getResourceProfile());
        out.writeBoolean(slot.getSequence() != null);
        if (slot.getSequence() != null) {
            out.writeUTF(slot.getSequence());
        }
        out.writeLong(slot.getOwnerJobID());
    }

    public static SlotAllocation readSlot(DataInputStream in, boolean assigned) throws IOException {
        if (!in.readBoolean()) {
            return null;
        }
        MemberEndpoint worker = readEndpoint(in);
        int slotId = in.readInt();
        ResourceProfile resources = readResource(in);
        String token = in.readBoolean() ? in.readUTF() : null;
        SlotAllocation slot = SlotAllocation.create(worker, slotId, resources, token);
        slot.assign(in.readLong());
        if (!assigned) {
            slot.unassigned();
        }
        return slot;
    }

    private static void writeSlots(DataOutputStream out, SlotAllocation[] slots)
            throws IOException {
        out.writeInt(slots == null ? -1 : slots.length);
        if (slots != null) {
            for (SlotAllocation slot : slots) {
                writeSlot(out, slot);
            }
        }
    }

    private static int readCount(DataInputStream in) throws IOException {
        int count = in.readInt();
        if (count < -1 || count > in.available() || count > 1_000_000) {
            throw new ProtocolException("Invalid inventory count " + count);
        }
        return count;
    }

    private static SlotAllocation[] readSlots(DataInputStream in, boolean assigned)
            throws IOException {
        int count = readCount(in);
        if (count == -1) {
            return null;
        }
        SlotAllocation[] result = new SlotAllocation[count];
        for (int i = 0; i < count; i++) {
            result[i] = readSlot(in, assigned);
        }
        return result;
    }

    private static void writeOptionalResource(DataOutputStream out, ResourceProfile value)
            throws IOException {
        out.writeBoolean(value != null);
        if (value != null) {
            writeResource(out, value);
        }
    }

    private static void writePercentage(DataOutputStream out, Double value) throws IOException {
        out.writeBoolean(value != null);
        if (value != null) {
            out.writeDouble(value);
        }
    }

    public static void writeWorker(DataOutputStream out, WorkerResources worker)
            throws IOException {
        out.writeBoolean(worker != null);
        if (worker == null) {
            return;
        }
        writeEndpoint(out, worker.endpoint());
        writeOptionalResource(out, worker.getProfile());
        writeOptionalResource(out, worker.getUnassignedResource());
        out.writeBoolean(worker.isDynamicSlot());
        writeSlots(out, worker.getAssignedSlots());
        writeSlots(out, worker.getUnassignedSlots());
        Map<String, String> tags = worker.getAttributes();
        out.writeInt(tags == null ? -1 : tags.size());
        if (tags != null) {
            for (Map.Entry<String, String> entry : tags.entrySet()) {
                out.writeUTF(entry.getKey());
                out.writeUTF(entry.getValue());
            }
        }
        SystemLoadInfo load = worker.getSystemLoadInfo();
        out.writeBoolean(load != null);
        if (load != null) {
            writePercentage(out, load.getMemPercentage());
            writePercentage(out, load.getCpuPercentage());
        }
    }

    public static WorkerResources readWorker(DataInputStream in) throws IOException {
        if (!in.readBoolean()) {
            return null;
        }
        WorkerResources worker = new WorkerResources(readEndpoint(in));
        worker.setProfile(in.readBoolean() ? readResource(in) : null);
        worker.setUnassignedResource(in.readBoolean() ? readResource(in) : null);
        worker.setDynamicSlot(in.readBoolean());
        worker.setAssignedSlots(readSlots(in, true));
        worker.setUnassignedSlots(readSlots(in, false));
        int count = readCount(in);
        if (count >= 0) {
            Map<String, String> tags = new LinkedHashMap<>();
            for (int i = 0; i < count; i++) {
                if (tags.put(in.readUTF(), in.readUTF()) != null) {
                    throw new ProtocolException("Duplicate worker attribute");
                }
            }
            worker.setAttributes(tags);
        }
        if (in.readBoolean()) {
            Double memory = in.readBoolean() ? in.readDouble() : null;
            Double cpu = in.readBoolean() ? in.readDouble() : null;
            worker.setSystemLoadInfo(new SystemLoadInfo(memory, cpu));
        }
        return worker;
    }

    public static void writeJarId(DataOutputStream out, ConnectorJarIdentifier id)
            throws IOException {
        MemberRpcFrame.writeBytes(out, id.getConnectorJarID());
        out.writeUTF(id.getType().name());
        out.writeUTF(id.getFileName());
        out.writeUTF(id.getStoragePath());
    }

    public static ConnectorJarIdentifier readJarId(DataInputStream in) throws IOException {
        byte[] key = MemberRpcFrame.readBytes(in);
        ConnectorJarType type = ConnectorJarType.valueOf(in.readUTF());
        return ConnectorJarIdentifier.of(key, type, in.readUTF(), in.readUTF());
    }
}
