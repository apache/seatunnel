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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceSnapshot;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;

import com.hazelcast.cluster.Address;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Wire format of the worker resource control surface.
 *
 * <p>These methods used to be implemented inside Hazelcast {@code Operation} classes, so the
 * resource manager could only talk to a worker over the Hazelcast transport. The bodies now live in
 * {@link ResourceRpcService} and speak {@link RpcMethod} plus a versioned frame, so the Hazelcast
 * envelope and the quorum transport call the same handler.
 *
 * <p>The frames encode the resource domain objects field by field instead of relying on Hazelcast
 * serialization, which keeps the payload schema owned by the method and lets the quorum transport
 * carry it unchanged.
 */
@Experimental
public final class ResourceRpc {

    /** Reports the latest resource state of a worker to the resource manager. */
    public static final RpcMethod WORKER_HEARTBEAT = new RpcMethod("Resource", "workerHeartbeat");

    /** Reads the worker profile a slot service publishes after allocation changes. */
    public static final RpcMethod SYNC_WORKER_PROFILE =
            new RpcMethod("Resource", "syncWorkerProfile");

    /** Drops every slot a worker reserved for the previous coordinator generation. */
    public static final RpcMethod RESET_RESOURCE = new RpcMethod("Resource", "resetResource");

    /** Reserves one slot on a worker for a job. */
    public static final RpcMethod REQUEST_SLOT = new RpcMethod("Resource", "requestSlot");

    /** Returns a slot of a worker to the free pool. */
    public static final RpcMethod RELEASE_SLOT = new RpcMethod("Resource", "releaseSlot");

    /** Reads the worker resource snapshot collected by the coordinator. */
    public static final RpcMethod WORKER_RESOURCES = new RpcMethod("Resource", "workerResources");

    private static final int MAGIC = 0x53545231;
    private static final int FORMAT_VERSION = 1;

    private ResourceRpc() {}

    /**
     * Encodes a worker heartbeat.
     *
     * @param profile resource state the worker reports
     * @return frame bytes
     */
    public static byte[] encodeWorkerHeartbeatRequest(WorkerProfile profile) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeWorkerProfile(out, profile);
                });
    }

    /**
     * Decodes a worker heartbeat.
     *
     * @param payload frame bytes produced by {@link #encodeWorkerHeartbeatRequest}
     * @return resource state the worker reported
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static WorkerProfile decodeWorkerHeartbeatRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return readWorkerProfile(in);
                });
    }

    /**
     * Encodes a worker profile response. A {@code null} profile is encoded as absent.
     *
     * @param profile worker profile, or {@code null} when the node runs no slot service
     * @return frame bytes
     */
    public static byte[] encodeWorkerProfileResponse(WorkerProfile profile) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeNullableWorkerProfile(out, profile);
                });
    }

    /**
     * Decodes a worker profile response.
     *
     * @param payload frame bytes produced by {@link #encodeWorkerProfileResponse}
     * @return worker profile, or {@code null} when none was reported
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static WorkerProfile decodeWorkerProfileResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return readNullableWorkerProfile(in);
                });
    }

    /** @return frame bytes of a request that carries no field */
    public static byte[] encodeEmptyRequest() {
        return toBytes(ResourceRpc::writeHeader);
    }

    /**
     * Validates a request that carries no field.
     *
     * @param payload frame bytes produced by {@link #encodeEmptyRequest}
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static void decodeEmptyRequest(byte[] payload) {
        fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return Boolean.TRUE;
                });
    }

    /** @return frame bytes of a response that carries no field */
    public static byte[] encodeEmptyResponse() {
        return toBytes(ResourceRpc::writeHeader);
    }

    /**
     * Validates a response that carries no field.
     *
     * @param payload frame bytes produced by {@link #encodeEmptyResponse}
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static void decodeEmptyResponse(byte[] payload) {
        fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return Boolean.TRUE;
                });
    }

    /**
     * Encodes a slot request.
     *
     * @param jobId job the slot is reserved for
     * @param resourceProfile resources the slot must provide
     * @return frame bytes
     */
    public static byte[] encodeRequestSlotRequest(long jobId, ResourceProfile resourceProfile) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                    writeResourceProfile(out, resourceProfile);
                });
    }

    /**
     * Decodes a slot request.
     *
     * @param payload frame bytes produced by {@link #encodeRequestSlotRequest}
     * @return decoded slot request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static RequestSlotRequest decodeRequestSlotRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    long jobId = in.readLong();
                    return new RequestSlotRequest(jobId, readResourceProfile(in));
                });
    }

    /**
     * Encodes the answer of a slot request.
     *
     * @param profile slot allocation and worker state, or {@code null} when no slot was available
     * @return frame bytes
     */
    public static byte[] encodeSlotAndWorkerProfileResponse(SlotAndWorkerProfile profile) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeBoolean(profile != null);
                    if (profile != null) {
                        writeNullableWorkerProfile(out, profile.getWorkerProfile());
                        writeNullableSlotProfile(out, profile.getSlotProfile());
                    }
                });
    }

    /**
     * Decodes the answer of a slot request.
     *
     * @param payload frame bytes produced by {@link #encodeSlotAndWorkerProfileResponse}
     * @return slot allocation and worker state, or {@code null} when no slot was available
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static SlotAndWorkerProfile decodeSlotAndWorkerProfileResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    if (!in.readBoolean()) {
                        return null;
                    }
                    return new SlotAndWorkerProfile(
                            readNullableWorkerProfile(in), readNullableSlotProfile(in));
                });
    }

    /**
     * Encodes a slot release.
     *
     * @param jobId job the slot belonged to
     * @param slotProfile slot to return
     * @return frame bytes
     */
    public static byte[] encodeReleaseSlotRequest(long jobId, SlotProfile slotProfile) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                    writeSlotProfile(out, slotProfile);
                });
    }

    /**
     * Decodes a slot release.
     *
     * @param payload frame bytes produced by {@link #encodeReleaseSlotRequest}
     * @return decoded slot release
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static ReleaseSlotRequest decodeReleaseSlotRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    long jobId = in.readLong();
                    return new ReleaseSlotRequest(jobId, readSlotProfile(in));
                });
    }

    /**
     * Encodes the worker resource snapshot of a coordinator.
     *
     * @param snapshot snapshot to encode, or {@code null} when none was collected
     * @return frame bytes
     */
    public static byte[] encodeWorkerResourceSnapshotResponse(WorkerResourceSnapshot snapshot) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeBoolean(snapshot != null);
                    if (snapshot == null) {
                        return;
                    }
                    out.writeBoolean(snapshot.isAvailable());
                    out.writeLong(snapshot.getCollectedAt());
                    List<WorkerResourceDiagnostic> workers = snapshot.getWorkers();
                    if (workers == null) {
                        out.writeInt(-1);
                        return;
                    }
                    out.writeInt(workers.size());
                    for (WorkerResourceDiagnostic worker : workers) {
                        writeWorkerResourceDiagnostic(out, worker);
                    }
                });
    }

    /**
     * Decodes the worker resource snapshot of a coordinator.
     *
     * @param payload frame bytes produced by {@link #encodeWorkerResourceSnapshotResponse}
     * @return snapshot, or {@code null} when none was collected
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static WorkerResourceSnapshot decodeWorkerResourceSnapshotResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    if (!in.readBoolean()) {
                        return null;
                    }
                    boolean available = in.readBoolean();
                    long collectedAt = in.readLong();
                    int size = in.readInt();
                    List<WorkerResourceDiagnostic> workers = null;
                    if (size >= 0) {
                        workers = new ArrayList<>(size);
                        for (int i = 0; i < size; i++) {
                            workers.add(readWorkerResourceDiagnostic(in));
                        }
                    }
                    return new WorkerResourceSnapshot(available, collectedAt, workers);
                });
    }

    /** Decoded slot request. */
    public static final class RequestSlotRequest {

        private final long jobId;
        private final ResourceProfile resourceProfile;

        private RequestSlotRequest(long jobId, ResourceProfile resourceProfile) {
            this.jobId = jobId;
            this.resourceProfile = resourceProfile;
        }

        /**
         * Returns the job the slot is reserved for.
         *
         * @return job identity
         */
        public long getJobId() {
            return jobId;
        }

        /**
         * Returns the resources the slot must provide.
         *
         * @return requested resources
         */
        public ResourceProfile getResourceProfile() {
            return resourceProfile;
        }
    }

    /** Decoded slot release. */
    public static final class ReleaseSlotRequest {

        private final long jobId;
        private final SlotProfile slotProfile;

        private ReleaseSlotRequest(long jobId, SlotProfile slotProfile) {
            this.jobId = jobId;
            this.slotProfile = slotProfile;
        }

        /**
         * Returns the job the slot belonged to.
         *
         * @return job identity
         */
        public long getJobId() {
            return jobId;
        }

        /**
         * Returns the slot to return.
         *
         * @return slot profile
         */
        public SlotProfile getSlotProfile() {
            return slotProfile;
        }
    }

    private static void writeHeader(DataOutputStream out) throws IOException {
        out.writeInt(MAGIC);
        out.writeByte(FORMAT_VERSION);
    }

    private static void readHeader(DataInputStream in) throws IOException {
        int magic = in.readInt();
        if (magic != MAGIC) {
            throw new ClusterException(
                    "Not a SeaTunnel resource frame: expected magic 0x"
                            + Integer.toHexString(MAGIC)
                            + " but found 0x"
                            + Integer.toHexString(magic));
        }
        int version = in.readByte() & 0xFF;
        if (version != FORMAT_VERSION) {
            throw new ClusterException(
                    "Unsupported resource frame version "
                            + version
                            + "; this node speaks version "
                            + FORMAT_VERSION);
        }
    }

    private static void writeNullableWorkerProfile(DataOutputStream out, WorkerProfile profile)
            throws IOException {
        out.writeBoolean(profile != null);
        if (profile != null) {
            writeWorkerProfile(out, profile);
        }
    }

    private static WorkerProfile readNullableWorkerProfile(DataInputStream in) throws IOException {
        return in.readBoolean() ? readWorkerProfile(in) : null;
    }

    private static void writeWorkerProfile(DataOutputStream out, WorkerProfile profile)
            throws IOException {
        writeAddress(out, profile.getAddress());
        writeNullableResourceProfile(out, profile.getProfile());
        writeNullableResourceProfile(out, profile.getUnassignedResource());
        out.writeBoolean(profile.isDynamicSlot());
        writeSlotProfiles(out, profile.getAssignedSlots());
        writeSlotProfiles(out, profile.getUnassignedSlots());
        writeAttributes(out, profile.getAttributes());
        SystemLoadInfo load = profile.getSystemLoadInfo();
        out.writeBoolean(load != null);
        if (load != null) {
            writeNullableDouble(out, load.getMemPercentage());
            writeNullableDouble(out, load.getCpuPercentage());
        }
    }

    private static WorkerProfile readWorkerProfile(DataInputStream in) throws IOException {
        Address address = readAddress(in);
        ResourceProfile profile = readNullableResourceProfile(in);
        ResourceProfile unassignedResource = readNullableResourceProfile(in);
        boolean dynamicSlot = in.readBoolean();
        SlotProfile[] assignedSlots = readSlotProfiles(in);
        SlotProfile[] unassignedSlots = readSlotProfiles(in);
        Map<String, String> attributes = readAttributes(in);
        boolean hasLoad = in.readBoolean();
        SystemLoadInfo load = null;
        if (hasLoad) {
            load = new SystemLoadInfo(readNullableDouble(in), readNullableDouble(in));
        }
        WorkerProfile workerProfile =
                new WorkerProfile(
                        address,
                        profile,
                        unassignedResource,
                        dynamicSlot,
                        assignedSlots,
                        unassignedSlots,
                        attributes);
        workerProfile.setSystemLoadInfo(load);
        return workerProfile;
    }

    private static void writeSlotProfiles(DataOutputStream out, SlotProfile[] profiles)
            throws IOException {
        if (profiles == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(profiles.length);
        for (SlotProfile profile : profiles) {
            writeNullableSlotProfile(out, profile);
        }
    }

    private static SlotProfile[] readSlotProfiles(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            return null;
        }
        SlotProfile[] profiles = new SlotProfile[length];
        for (int i = 0; i < length; i++) {
            profiles[i] = readNullableSlotProfile(in);
        }
        return profiles;
    }

    private static void writeNullableSlotProfile(DataOutputStream out, SlotProfile profile)
            throws IOException {
        out.writeBoolean(profile != null);
        if (profile != null) {
            writeSlotProfile(out, profile);
        }
    }

    private static SlotProfile readNullableSlotProfile(DataInputStream in) throws IOException {
        return in.readBoolean() ? readSlotProfile(in) : null;
    }

    private static void writeSlotProfile(DataOutputStream out, SlotProfile profile)
            throws IOException {
        writeAddress(out, profile.getWorker());
        out.writeInt(profile.getSlotID());
        out.writeLong(profile.getOwnerJobID());
        out.writeBoolean(profile.isAssigned());
        writeNullableResourceProfile(out, profile.getResourceProfile());
        writeString(out, profile.getSequence());
    }

    private static SlotProfile readSlotProfile(DataInputStream in) throws IOException {
        Address worker = readAddress(in);
        int slotId = in.readInt();
        long ownerJobId = in.readLong();
        boolean assigned = in.readBoolean();
        ResourceProfile resourceProfile = readNullableResourceProfile(in);
        String sequence = readString(in);
        SlotProfile profile = new SlotProfile(worker, slotId, resourceProfile, sequence);
        profile.assign(ownerJobId);
        if (!assigned) {
            profile.unassigned();
        }
        return profile;
    }

    private static void writeNullableResourceProfile(DataOutputStream out, ResourceProfile profile)
            throws IOException {
        out.writeBoolean(profile != null);
        if (profile != null) {
            writeResourceProfile(out, profile);
        }
    }

    private static ResourceProfile readNullableResourceProfile(DataInputStream in)
            throws IOException {
        return in.readBoolean() ? readResourceProfile(in) : null;
    }

    private static void writeResourceProfile(DataOutputStream out, ResourceProfile profile)
            throws IOException {
        out.writeInt(profile.getCpu().getCore());
        out.writeLong(profile.getHeapMemory().getBytes());
    }

    private static ResourceProfile readResourceProfile(DataInputStream in) throws IOException {
        return new ResourceProfile(CPU.of(in.readInt()), Memory.of(in.readLong()));
    }

    private static void writeAddress(DataOutputStream out, Address address) throws IOException {
        out.writeBoolean(address != null);
        if (address != null) {
            writeString(out, address.getHost());
            out.writeInt(address.getPort());
        }
    }

    private static Address readAddress(DataInputStream in) throws IOException {
        if (!in.readBoolean()) {
            return null;
        }
        return new Address(readString(in), in.readInt());
    }

    private static void writeWorkerResourceDiagnostic(
            DataOutputStream out, WorkerResourceDiagnostic worker) throws IOException {
        writeString(out, worker.getAddress());
        writeAttributes(out, worker.getTags());
        out.writeInt(worker.getTotalSlots());
        out.writeInt(worker.getFreeSlots());
        out.writeInt(worker.getUsedSlots());
        out.writeBoolean(worker.isDynamicSlot());
        writeNullableInteger(out, worker.getTotalCpuCores());
        writeNullableInteger(out, worker.getAvailableCpuCores());
        writeNullableLong(out, worker.getTotalHeapMemoryBytes());
        writeNullableLong(out, worker.getAvailableHeapMemoryBytes());
        writeNullableDouble(out, worker.getCpuUsage());
        writeNullableDouble(out, worker.getMemUsage());
        List<Long> runningJobIds = worker.getRunningJobIds();
        if (runningJobIds == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(runningJobIds.size());
            for (Long jobId : runningJobIds) {
                writeNullableLong(out, jobId);
            }
        }
    }

    private static WorkerResourceDiagnostic readWorkerResourceDiagnostic(DataInputStream in)
            throws IOException {
        String address = readString(in);
        Map<String, String> tags = readAttributes(in);
        int totalSlots = in.readInt();
        int freeSlots = in.readInt();
        int usedSlots = in.readInt();
        boolean dynamicSlot = in.readBoolean();
        Integer totalCpuCores = readNullableInteger(in);
        Integer availableCpuCores = readNullableInteger(in);
        Long totalHeapMemoryBytes = readNullableLong(in);
        Long availableHeapMemoryBytes = readNullableLong(in);
        Double cpuUsage = readNullableDouble(in);
        Double memUsage = readNullableDouble(in);
        int jobCount = in.readInt();
        List<Long> runningJobIds = null;
        if (jobCount >= 0) {
            runningJobIds = new ArrayList<>(jobCount);
            for (int i = 0; i < jobCount; i++) {
                runningJobIds.add(readNullableLong(in));
            }
        }
        return new WorkerResourceDiagnostic(
                address,
                tags,
                totalSlots,
                freeSlots,
                usedSlots,
                dynamicSlot,
                totalCpuCores,
                availableCpuCores,
                totalHeapMemoryBytes,
                availableHeapMemoryBytes,
                cpuUsage,
                memUsage,
                runningJobIds);
    }

    private static void writeNullableInteger(DataOutputStream out, Integer value)
            throws IOException {
        out.writeBoolean(value != null);
        if (value != null) {
            out.writeInt(value);
        }
    }

    private static Integer readNullableInteger(DataInputStream in) throws IOException {
        return in.readBoolean() ? in.readInt() : null;
    }

    private static void writeNullableLong(DataOutputStream out, Long value) throws IOException {
        out.writeBoolean(value != null);
        if (value != null) {
            out.writeLong(value);
        }
    }

    private static Long readNullableLong(DataInputStream in) throws IOException {
        return in.readBoolean() ? in.readLong() : null;
    }

    private static void writeAttributes(DataOutputStream out, Map<String, String> attributes)
            throws IOException {
        if (attributes == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(attributes.size());
        for (Map.Entry<String, String> entry : attributes.entrySet()) {
            writeString(out, entry.getKey());
            writeString(out, entry.getValue());
        }
    }

    private static Map<String, String> readAttributes(DataInputStream in) throws IOException {
        int size = in.readInt();
        if (size < 0) {
            return null;
        }
        Map<String, String> attributes = new HashMap<>(size);
        for (int i = 0; i < size; i++) {
            attributes.put(readString(in), readString(in));
        }
        return attributes;
    }

    private static void writeNullableDouble(DataOutputStream out, Double value) throws IOException {
        out.writeBoolean(value != null);
        if (value != null) {
            out.writeDouble(value);
        }
    }

    private static Double readNullableDouble(DataInputStream in) throws IOException {
        return in.readBoolean() ? in.readDouble() : null;
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            return null;
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static byte[] toBytes(Writer writer) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(128);
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            writer.write(out);
        } catch (IOException e) {
            throw new ClusterException("Failed to encode a resource frame", e);
        }
        return buffer.toByteArray();
    }

    private static <T> T fromBytes(byte[] payload, Reader<T> reader) {
        if (payload == null) {
            throw new ClusterException("Resource frame must not be null");
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            return reader.read(in);
        } catch (IOException e) {
            throw new ClusterException("Malformed resource frame", e);
        }
    }

    @FunctionalInterface
    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    @FunctionalInterface
    private interface Reader<T> {
        T read(DataInputStream in) throws IOException;
    }
}
