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
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.core.protocol.CoordinatorClientProtocol;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Wire format of the coordinator control surface.
 *
 * <p>These methods used to be implemented inside Hazelcast {@code Operation} classes, which meant
 * the business code could only run on the Hazelcast control plane. The bodies now live in {@link
 * CoordinatorRpcService} and speak {@link RpcMethod} plus a versioned frame, so the same handler is
 * reachable from the Hazelcast envelope today and from the gRPC transport later. The frames carry a
 * magic number and a format version, so a peer speaking another version fails with an explicit
 * message instead of misreading a status request as a port request.
 */
@Experimental
public final class CoordinatorRpc {

    /** Reads the status of one job from the coordinator. */
    public static final RpcMethod JOB_STATUS = CoordinatorClientProtocol.JOB_STATUS;

    /** Reads the REST HTTP port bound by this member. */
    public static final RpcMethod NODE_HTTP_PORT = new RpcMethod("Node", "httpPort");

    /** Reads the persisted detail of one finished job. */
    public static final RpcMethod JOB_DETAIL_STATUS = CoordinatorClientProtocol.JOB_DETAIL_STATUS;

    /** Lists every finished job of this coordinator. */
    public static final RpcMethod JOB_HISTORY = CoordinatorClientProtocol.JOB_HISTORY;

    /** Renders the cluster health metrics of this member. */
    public static final RpcMethod HEALTH_METRICS = CoordinatorClientProtocol.HEALTH_METRICS;

    /** Echoes a message through the server, used as a connectivity probe. */
    public static final RpcMethod PRINT_MESSAGE = CoordinatorClientProtocol.PRINT_MESSAGE;

    /** Renders the runtime task-to-vertex mapping of one job. */
    public static final RpcMethod JOB_TASK_MAPPING = new RpcMethod("Coordinator", "jobTaskMapping");

    /** Renders the runtime diagnostics of one job. */
    public static final RpcMethod JOB_DIAGNOSTICS = new RpcMethod("Coordinator", "jobDiagnostics");

    /** Renders the metrics of one job. */
    public static final RpcMethod JOB_METRICS = CoordinatorClientProtocol.JOB_METRICS;

    /** Renders the metrics of every running job. */
    public static final RpcMethod RUNNING_JOB_METRICS =
            CoordinatorClientProtocol.RUNNING_JOB_METRICS;

    /** Reports job lifecycle events to the event processor of the coordinator. */
    public static final RpcMethod REPORT_JOB_EVENTS =
            new RpcMethod("Coordinator", "reportJobEvents");

    /** Reports the runtime metrics snapshots of tasks to the coordinator. */
    public static final RpcMethod REPORT_METRICS = new RpcMethod("Coordinator", "reportMetrics");

    /** Submits a job description to the coordinator. */
    public static final RpcMethod SUBMIT_JOB = CoordinatorClientProtocol.SUBMIT_JOB;

    /** Waits for a job to reach a terminal state. */
    public static final RpcMethod JOB_RESULT = CoordinatorClientProtocol.JOB_RESULT;

    /** Cancels or stops a running job. */
    public static final RpcMethod CANCEL_JOB = CoordinatorClientProtocol.CANCEL_JOB;

    /** Triggers a savepoint and stops the job. */
    public static final RpcMethod SAVEPOINT_JOB = CoordinatorClientProtocol.SAVEPOINT_JOB;

    /** Reads the runtime DAG of one job. */
    public static final RpcMethod JOB_INFO = CoordinatorClientProtocol.JOB_INFO;

    /** Reads the latest checkpoint data of one job. */
    public static final RpcMethod JOB_CHECKPOINT_DATA =
            CoordinatorClientProtocol.JOB_CHECKPOINT_DATA;

    /** Reads the checkpoint overview of one job. */
    public static final RpcMethod CHECKPOINT_OVERVIEW =
            CoordinatorClientProtocol.CHECKPOINT_OVERVIEW;

    /** Reads the checkpoint history of one pipeline. */
    public static final RpcMethod CHECKPOINT_HISTORY = CoordinatorClientProtocol.CHECKPOINT_HISTORY;

    /** Allocates the identity of the next job. */
    public static final RpcMethod NEW_JOB_ID = CoordinatorClientProtocol.NEW_JOB_ID;

    /** Stores one connector jar on the coordinator and distributes it to the workers. */
    public static final RpcMethod UPLOAD_CONNECTOR_JAR =
            CoordinatorClientProtocol.UPLOAD_CONNECTOR_JAR;

    // NODE_HTTP_PORT is deliberately absent: every node binds its own REST listener, so the
    // method must answer from the node that receives it instead of redirecting to the leader.
    private static final Set<RpcMethod> COORDINATOR_METHODS =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList(
                                    JOB_STATUS,
                                    JOB_DETAIL_STATUS,
                                    JOB_HISTORY,
                                    HEALTH_METRICS,
                                    PRINT_MESSAGE,
                                    JOB_TASK_MAPPING,
                                    JOB_DIAGNOSTICS,
                                    JOB_METRICS,
                                    RUNNING_JOB_METRICS,
                                    REPORT_JOB_EVENTS,
                                    REPORT_METRICS,
                                    SUBMIT_JOB,
                                    JOB_RESULT,
                                    CANCEL_JOB,
                                    SAVEPOINT_JOB,
                                    JOB_INFO,
                                    JOB_CHECKPOINT_DATA,
                                    CHECKPOINT_OVERVIEW,
                                    CHECKPOINT_HISTORY,
                                    NEW_JOB_ID,
                                    UPLOAD_CONNECTOR_JAR)));

    private static final int MAGIC = 0x53544331;
    private static final int FORMAT_VERSION = 1;

    private CoordinatorRpc() {}

    /**
     * Answers whether a method has to run on the node that owns job coordination.
     *
     * <p>The whole surface registered by {@link CoordinatorRpcService} belongs to that node: the
     * read methods need its coordinator, and the report methods write into its memory. A transport
     * uses this to redirect the call to the current leader instead of running it on a follower.
     *
     * @param method method to classify
     * @return {@code true} when only the coordinator may run the method
     */
    public static boolean requiresCoordinator(RpcMethod method) {
        return COORDINATOR_METHODS.contains(method);
    }

    /**
     * Encodes a job status request.
     *
     * @param jobId job identity
     * @return frame bytes
     */
    public static byte[] encodeJobStatusRequest(long jobId) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                });
    }

    /**
     * Decodes a job status request.
     *
     * @param payload frame bytes produced by {@link #encodeJobStatusRequest}
     * @return job identity
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static long decodeJobStatusRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return in.readLong();
                });
    }

    /**
     * Encodes a job status response.
     *
     * @param statusOrdinal ordinal of the {@code JobStatus} enum
     * @return frame bytes
     */
    public static byte[] encodeJobStatusResponse(int statusOrdinal) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeInt(statusOrdinal);
                });
    }

    /**
     * Decodes a job status response.
     *
     * @param payload frame bytes produced by {@link #encodeJobStatusResponse}
     * @return ordinal of the {@code JobStatus} enum
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static int decodeJobStatusResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return in.readInt();
                });
    }

    /** @return frame bytes of a node HTTP port request */
    public static byte[] encodeNodeHttpPortRequest() {
        return toBytes(CoordinatorRpc::writeHeader);
    }

    /**
     * Validates a node HTTP port request.
     *
     * @param payload frame bytes produced by {@link #encodeNodeHttpPortRequest}
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static void decodeNodeHttpPortRequest(byte[] payload) {
        fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return Boolean.TRUE;
                });
    }

    /**
     * Encodes a node HTTP port response.
     *
     * @param port bound or configured HTTP port
     * @return frame bytes
     */
    public static byte[] encodeNodeHttpPortResponse(int port) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeInt(port);
                });
    }

    /**
     * Decodes a node HTTP port response.
     *
     * @param payload frame bytes produced by {@link #encodeNodeHttpPortResponse}
     * @return bound or configured HTTP port
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static int decodeNodeHttpPortResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return in.readInt();
                });
    }

    /**
     * Encodes a job detail request.
     *
     * @param jobId job identity
     * @return frame bytes
     */
    public static byte[] encodeJobDetailStatusRequest(long jobId) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                });
    }

    /**
     * Decodes a job detail request.
     *
     * @param payload frame bytes produced by {@link #encodeJobDetailStatusRequest}
     * @return job identity
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static long decodeJobDetailStatusRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return in.readLong();
                });
    }

    /** @return frame bytes of a request that carries no field */
    public static byte[] encodeEmptyRequest() {
        return toBytes(CoordinatorRpc::writeHeader);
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

    /**
     * Encodes a message request.
     *
     * @param message message to echo, nullable
     * @return frame bytes
     */
    public static byte[] encodeMessageRequest(String message) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeString(out, message);
                });
    }

    /**
     * Decodes a message request.
     *
     * @param payload frame bytes produced by {@link #encodeMessageRequest}
     * @return the message, possibly {@code null}
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static String decodeMessageRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return readString(in);
                });
    }

    /**
     * Encodes job lifecycle events.
     *
     * @param events events to report
     * @return frame bytes
     */
    public static byte[] encodeJobEventsRequest(List<Event> events) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeSerialized(out, events);
                });
    }

    /**
     * Decodes job lifecycle events.
     *
     * @param payload frame bytes produced by {@link #encodeJobEventsRequest}
     * @return reported events, empty when the frame carried none
     * @throws ClusterException when the frame is malformed, of another version or carries an
     *     unreadable event list
     */
    @SuppressWarnings("unchecked")
    public static List<Event> decodeJobEventsRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    List<Event> events = (List<Event>) readSerialized(in);
                    return events == null ? Collections.emptyList() : events;
                });
    }

    /**
     * Encodes runtime task metrics snapshots.
     *
     * @param snapshot metrics snapshots by task, may be {@code null}
     * @return frame bytes
     */
    public static byte[] encodeMetricsSnapshotRequest(
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeSerialized(out, snapshot);
                });
    }

    /**
     * Decodes runtime task metrics snapshots.
     *
     * @param payload frame bytes produced by {@link #encodeMetricsSnapshotRequest}
     * @return metrics snapshots by task, or {@code null} when the frame carried none
     * @throws ClusterException when the frame is malformed, of another version or carries an
     *     unreadable snapshot map
     */
    @SuppressWarnings("unchecked")
    public static Map<TaskLocation, SeaTunnelMetricsContext> decodeMetricsSnapshotRequest(
            byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return (Map<TaskLocation, SeaTunnelMetricsContext>) readSerialized(in);
                });
    }

    /** @return frame bytes of a response that carries no field */
    public static byte[] encodeEmptyResponse() {
        return toBytes(CoordinatorRpc::writeHeader);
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
     * Encodes a text response.
     *
     * @param value response text, nullable
     * @return frame bytes
     */
    public static byte[] encodeTextResponse(String value) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeString(out, value);
                });
    }

    /**
     * Decodes a text response.
     *
     * @param payload frame bytes produced by {@link #encodeTextResponse}
     * @return the response text, possibly {@code null}
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static String decodeTextResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return readString(in);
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
                    "Not a SeaTunnel coordinator frame: expected magic 0x"
                            + Integer.toHexString(MAGIC)
                            + " but found 0x"
                            + Integer.toHexString(magic));
        }
        int version = in.readByte() & 0xFF;
        if (version != FORMAT_VERSION) {
            throw new ClusterException(
                    "Unsupported coordinator frame version "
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
        if (length > in.available()) {
            throw new ClusterException(
                    "Malformed coordinator frame: string of "
                            + length
                            + " bytes exceeds the "
                            + in.available()
                            + " remaining bytes");
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static void writeSerialized(DataOutputStream out, Object value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (ObjectOutputStream objectOut = new ObjectOutputStream(buffer)) {
            objectOut.writeObject(value);
        }
        byte[] serialized = buffer.toByteArray();
        out.writeInt(serialized.length);
        out.write(serialized);
    }

    private static Object readSerialized(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            return null;
        }
        byte[] serialized = new byte[length];
        in.readFully(serialized);
        try (ObjectInputStream objectIn =
                new ObjectInputStream(new ByteArrayInputStream(serialized))) {
            return objectIn.readObject();
        } catch (ClassNotFoundException e) {
            throw new ClusterException("Unable to decode a serialized frame value", e);
        }
    }

    private static byte[] toBytes(Writer writer) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(32);
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            writer.write(out);
        } catch (IOException e) {
            throw new ClusterException("Failed to encode a coordinator frame", e);
        }
        return buffer.toByteArray();
    }

    private static <T> T fromBytes(byte[] payload, Reader<T> reader) {
        if (payload == null) {
            throw new ClusterException("Coordinator frame must not be null");
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            return reader.read(in);
        } catch (IOException e) {
            throw new ClusterException("Malformed coordinator frame", e);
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
