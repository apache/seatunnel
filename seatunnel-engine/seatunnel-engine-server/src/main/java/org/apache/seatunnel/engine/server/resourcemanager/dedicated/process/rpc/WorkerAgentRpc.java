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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerLaunchRequest;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerProcessInfo;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Wire format of the worker agent control surface.
 *
 * <p>The three calls are ordinary engine RPC methods, so the same handlers run behind the in-memory
 * dispatcher in tests and behind the gRPC server in a cluster. The payloads carry their own magic
 * number and format version: a peer that speaks another version fails with an explicit message
 * instead of misreading a launch request as a list of processes.
 *
 * <p>Only identity and numeric limits travel over the wire, never job configuration.
 */
@Experimental
public final class WorkerAgentRpc {

    /** Starts one child worker on the agent's host. */
    public static final RpcMethod LAUNCH = new RpcMethod("WorkerAgent", "launch");

    /** Stops one child worker. */
    public static final RpcMethod TERMINATE = new RpcMethod("WorkerAgent", "terminate");

    /** Lists the child workers the host currently knows. */
    public static final RpcMethod PROCESSES = new RpcMethod("WorkerAgent", "processes");

    private static final int MAGIC = 0x53544131;
    private static final int FORMAT_VERSION = 1;
    private static final int MAX_PROCESS_ENTRIES = 100_000;

    private WorkerAgentRpc() {}

    /**
     * Encodes a launch request.
     *
     * @param request worker identity and numeric requirements
     * @return frame bytes
     */
    public static byte[] encodeLaunch(WorkerLaunchRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("request must not be null");
        }
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(request.getJobId());
                    writeString(out, request.getResourceId());
                    out.writeInt(request.getMemoryMb());
                    out.writeInt(request.getCpuCores());
                    out.writeInt(request.getSlots());
                });
    }

    /**
     * Decodes a launch request.
     *
     * @param payload frame bytes produced by {@link #encodeLaunch}
     * @return worker identity and numeric requirements
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static WorkerLaunchRequest decodeLaunch(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    long jobId = in.readLong();
                    String resourceId = readString(in);
                    int memoryMb = in.readInt();
                    int cpuCores = in.readInt();
                    int slots = in.readInt();
                    try {
                        return new WorkerLaunchRequest(
                                jobId, resourceId, memoryMb, cpuCores, slots);
                    } catch (IllegalArgumentException e) {
                        throw new ClusterException(
                                "Malformed worker launch request: " + e.getMessage(), e);
                    }
                });
    }

    /**
     * Encodes a terminate request.
     *
     * @param resourceId worker identity
     * @return frame bytes
     */
    public static byte[] encodeTerminate(String resourceId) {
        if (resourceId == null) {
            throw new IllegalArgumentException("resourceId must not be null");
        }
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeString(out, resourceId);
                });
    }

    /**
     * Decodes a terminate request.
     *
     * @param payload frame bytes produced by {@link #encodeTerminate}
     * @return worker identity
     * @throws ClusterException when the frame is malformed
     */
    public static String decodeTerminate(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    String resourceId = readString(in);
                    if (resourceId == null || resourceId.isEmpty()) {
                        throw new ClusterException("Worker terminate request has no resource id");
                    }
                    return resourceId;
                });
    }

    /**
     * Encodes a process-list request, which carries only the frame header.
     *
     * @return frame bytes
     */
    public static byte[] encodeProcessesRequest() {
        return toBytes(WorkerAgentRpc::writeHeader);
    }

    /**
     * Validates a process-list request.
     *
     * @param payload frame bytes produced by {@link #encodeProcessesRequest}
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static void decodeProcessesRequest(byte[] payload) {
        fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return Boolean.TRUE;
                });
    }

    /**
     * Encodes the agent's process list.
     *
     * @param processes processes to report
     * @return frame bytes
     */
    public static byte[] encodeProcesses(List<WorkerProcessInfo> processes) {
        List<WorkerProcessInfo> reported = processes == null ? Collections.emptyList() : processes;
        if (reported.size() > MAX_PROCESS_ENTRIES) {
            throw new IllegalArgumentException(
                    "Refusing to encode " + reported.size() + " worker processes");
        }
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeInt(reported.size());
                    for (WorkerProcessInfo process : reported) {
                        writeString(out, process.getResourceId());
                        out.writeLong(process.getOwnerJobId());
                        out.writeLong(process.getPid());
                        writeString(out, process.getState().name());
                    }
                });
    }

    /**
     * Decodes the agent's process list.
     *
     * @param payload frame bytes produced by {@link #encodeProcesses}
     * @return processes in the order the agent reported them
     * @throws ClusterException when the frame is malformed
     */
    public static List<WorkerProcessInfo> decodeProcesses(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    int count = in.readInt();
                    if (count < 0 || count > MAX_PROCESS_ENTRIES) {
                        throw new ClusterException(
                                "Worker process list length " + count + " is out of range");
                    }
                    List<WorkerProcessInfo> processes = new ArrayList<>(count);
                    for (int i = 0; i < count; i++) {
                        String resourceId = readString(in);
                        long ownerJobId = in.readLong();
                        long pid = in.readLong();
                        String state = readString(in);
                        try {
                            processes.add(
                                    new WorkerProcessInfo(
                                            resourceId,
                                            ownerJobId,
                                            pid,
                                            WorkerProcessInfo.State.valueOf(state)));
                        } catch (IllegalArgumentException e) {
                            throw new ClusterException(
                                    "Malformed worker process entry: " + e.getMessage(), e);
                        }
                    }
                    return processes;
                });
    }

    private static void writeHeader(DataOutputStream out) throws IOException {
        out.writeInt(MAGIC);
        out.writeByte(FORMAT_VERSION);
    }

    private static void readHeader(DataInputStream in) throws IOException {
        int magic = in.readInt();
        if (magic != MAGIC) {
            throw new ClusterException(
                    "Not a SeaTunnel worker agent frame: expected magic 0x"
                            + Integer.toHexString(MAGIC)
                            + " but found 0x"
                            + Integer.toHexString(magic));
        }
        int version = in.readByte() & 0xFF;
        if (version != FORMAT_VERSION) {
            throw new ClusterException(
                    "Unsupported worker agent frame version "
                            + version
                            + "; this agent speaks version "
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
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(128);
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            writer.write(out);
        } catch (IOException e) {
            throw new ClusterException("Failed to encode a worker agent frame", e);
        }
        return buffer.toByteArray();
    }

    private static <T> T fromBytes(byte[] payload, Reader<T> reader) {
        if (payload == null) {
            throw new ClusterException("Worker agent frame must not be null");
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            return reader.read(in);
        } catch (IOException e) {
            throw new ClusterException("Malformed worker agent frame", e);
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
