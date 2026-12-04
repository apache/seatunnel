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
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseManager;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Wire format of the worker membership surface served by the coordinator.
 *
 * <p>A worker on the quorum control plane registers, heartbeats and learns the epoch it must carry
 * on every later call through these methods. The handlers call the coordinator directly, so the
 * lease state machine and the committed {@code WorkerRegistered}/{@code WorkerFenced} records are
 * the same whichever transport delivered the call.
 */
@Experimental
public final class MembershipRpc {

    /** Registers or renews a worker process and returns its epoch. */
    public static final RpcMethod REGISTER_WORKER = new RpcMethod("Membership", "registerWorker");

    /** Renews a worker lease. */
    public static final RpcMethod WORKER_HEARTBEAT = new RpcMethod("Membership", "workerHeartbeat");

    private static final int MAGIC = 0x53544D50;
    private static final int FORMAT_VERSION = 1;

    private MembershipRpc() {}

    /**
     * Encodes a worker registration.
     *
     * @param workerId stable worker identity
     * @param processInstanceId identity of the registering process
     * @param address address used by the control plane
     * @return frame bytes
     */
    public static byte[] encodeRegisterWorkerRequest(
            String workerId, String processInstanceId, String address) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeString(out, workerId);
                    writeString(out, processInstanceId);
                    writeString(out, address);
                });
    }

    /**
     * Decodes a worker registration.
     *
     * @param payload frame bytes produced by {@link #encodeRegisterWorkerRequest}
     * @return the registration request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static RegisterWorkerRequest decodeRegisterWorkerRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return new RegisterWorkerRequest(
                            readString(in), readString(in), readString(in));
                });
    }

    /**
     * Encodes a registration decision.
     *
     * @param result decision of the coordinator
     * @return frame bytes
     */
    public static byte[] encodeRegisterWorkerResponse(
            WorkerLeaseManager.RegistrationResult result) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeBoolean(result.isAccepted());
                    writeString(out, result.getWorkerId());
                    out.writeLong(result.getEpoch());
                    writeString(out, result.getReplacedProcessInstanceId());
                    writeString(out, result.getRejectionReason());
                });
    }

    /**
     * Decodes a registration decision.
     *
     * @param payload frame bytes produced by {@link #encodeRegisterWorkerResponse}
     * @return the decision
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static RegisterWorkerResponse decodeRegisterWorkerResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return new RegisterWorkerResponse(
                            in.readBoolean(),
                            readString(in),
                            in.readLong(),
                            readString(in),
                            readString(in));
                });
    }

    /**
     * Encodes a heartbeat.
     *
     * @param workerId worker identity
     * @param processInstanceId process that sends the heartbeat
     * @param epoch epoch returned by registration
     * @return frame bytes
     */
    public static byte[] encodeHeartbeatRequest(
            String workerId, String processInstanceId, long epoch) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeString(out, workerId);
                    writeString(out, processInstanceId);
                    out.writeLong(epoch);
                });
    }

    /**
     * Decodes a heartbeat.
     *
     * @param payload frame bytes produced by {@link #encodeHeartbeatRequest}
     * @return the heartbeat request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static HeartbeatRequest decodeHeartbeatRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return new HeartbeatRequest(readString(in), readString(in), in.readLong());
                });
    }

    /**
     * Encodes a heartbeat decision.
     *
     * @param result decision of the coordinator
     * @return frame bytes
     */
    public static byte[] encodeHeartbeatResponse(WorkerLeaseManager.HeartbeatResult result) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeBoolean(result.isAccepted());
                    out.writeLong(result.getCurrentEpoch());
                    writeString(out, result.getRejectionReason());
                });
    }

    /**
     * Decodes a heartbeat decision.
     *
     * @param payload frame bytes produced by {@link #encodeHeartbeatResponse}
     * @return the decision
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static HeartbeatResponse decodeHeartbeatResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return new HeartbeatResponse(in.readBoolean(), in.readLong(), readString(in));
                });
    }

    /** Decoded worker registration. */
    public static final class RegisterWorkerRequest {

        private final String workerId;
        private final String processInstanceId;
        private final String address;

        private RegisterWorkerRequest(String workerId, String processInstanceId, String address) {
            this.workerId = workerId;
            this.processInstanceId = processInstanceId;
            this.address = address;
        }

        public String getWorkerId() {
            return workerId;
        }

        public String getProcessInstanceId() {
            return processInstanceId;
        }

        public String getAddress() {
            return address;
        }
    }

    /** Decoded registration decision. */
    public static final class RegisterWorkerResponse {

        private final boolean accepted;
        private final String workerId;
        private final long epoch;
        private final String replacedProcessInstanceId;
        private final String rejectionReason;

        private RegisterWorkerResponse(
                boolean accepted,
                String workerId,
                long epoch,
                String replacedProcessInstanceId,
                String rejectionReason) {
            this.accepted = accepted;
            this.workerId = workerId;
            this.epoch = epoch;
            this.replacedProcessInstanceId = replacedProcessInstanceId;
            this.rejectionReason = rejectionReason;
        }

        public boolean isAccepted() {
            return accepted;
        }

        public String getWorkerId() {
            return workerId;
        }

        public long getEpoch() {
            return epoch;
        }

        public String getReplacedProcessInstanceId() {
            return replacedProcessInstanceId;
        }

        public String getRejectionReason() {
            return rejectionReason;
        }
    }

    /** Decoded heartbeat. */
    public static final class HeartbeatRequest {

        private final String workerId;
        private final String processInstanceId;
        private final long epoch;

        private HeartbeatRequest(String workerId, String processInstanceId, long epoch) {
            this.workerId = workerId;
            this.processInstanceId = processInstanceId;
            this.epoch = epoch;
        }

        public String getWorkerId() {
            return workerId;
        }

        public String getProcessInstanceId() {
            return processInstanceId;
        }

        public long getEpoch() {
            return epoch;
        }
    }

    /** Decoded heartbeat decision. */
    public static final class HeartbeatResponse {

        private final boolean accepted;
        private final long currentEpoch;
        private final String rejectionReason;

        private HeartbeatResponse(boolean accepted, long currentEpoch, String rejectionReason) {
            this.accepted = accepted;
            this.currentEpoch = currentEpoch;
            this.rejectionReason = rejectionReason;
        }

        public boolean isAccepted() {
            return accepted;
        }

        public long getCurrentEpoch() {
            return currentEpoch;
        }

        public String getRejectionReason() {
            return rejectionReason;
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
                    "Not a worker membership frame: expected magic 0x"
                            + Integer.toHexString(MAGIC)
                            + " but found 0x"
                            + Integer.toHexString(magic));
        }
        int version = in.readByte() & 0xFF;
        if (version != FORMAT_VERSION) {
            throw new ClusterException(
                    "Unsupported worker membership frame version "
                            + version
                            + "; this node speaks version "
                            + FORMAT_VERSION);
        }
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
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(32);
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            writer.write(out);
        } catch (IOException e) {
            throw new ClusterException("Failed to encode a worker membership frame", e);
        }
        return buffer.toByteArray();
    }

    private static <T> T fromBytes(byte[] payload, Reader<T> reader) {
        if (payload == null) {
            throw new ClusterException("Worker membership frame must not be null");
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            return reader.read(in);
        } catch (IOException e) {
            throw new ClusterException("Malformed worker membership frame", e);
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
