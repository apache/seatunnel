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

package org.apache.seatunnel.engine.core.protocol;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Wire contract between an external client and the coordinator.
 *
 * <p>The engine's own control plane exposes these methods over gRPC, and the Hazelcast control
 * plane answers the same business calls through its client protocol. The frames are versioned and
 * self-describing, so a client speaking another version fails with an explicit message instead of
 * misreading a status request as a checkpoint request.
 *
 * <p>The frames live in the core module, not in the server: the client artifact must not depend on
 * the server implementation. The server's {@code CoordinatorRpc} keeps the same frames for its
 * Hazelcast envelopes, and a server-side test compares the two byte for byte.
 */
@Experimental
public final class CoordinatorClientProtocol {

    /** Reads the status of one job from the coordinator. */
    public static final RpcMethod JOB_STATUS = new RpcMethod("Coordinator", "jobStatus");

    /** Reads the persisted detail of one finished job. */
    public static final RpcMethod JOB_DETAIL_STATUS =
            new RpcMethod("Coordinator", "jobDetailStatus");

    /** Lists every finished job of this coordinator. */
    public static final RpcMethod JOB_HISTORY = new RpcMethod("Coordinator", "jobHistory");

    /** Renders the cluster health metrics of the coordinator. */
    public static final RpcMethod HEALTH_METRICS = new RpcMethod("Health", "metrics");

    /** Echoes a message through the server, used as a connectivity probe. */
    public static final RpcMethod PRINT_MESSAGE = new RpcMethod("Node", "printMessage");

    /** Renders the metrics of one job. */
    public static final RpcMethod JOB_METRICS = new RpcMethod("Coordinator", "jobMetrics");

    /** Renders the metrics of every running job. */
    public static final RpcMethod RUNNING_JOB_METRICS =
            new RpcMethod("Coordinator", "runningJobMetrics");

    /** Submits a job description to the coordinator. */
    public static final RpcMethod SUBMIT_JOB = new RpcMethod("Coordinator", "submitJob");

    /** Waits for a job to reach a terminal state. */
    public static final RpcMethod JOB_RESULT = new RpcMethod("Coordinator", "jobResult");

    /** Cancels or stops a running job. */
    public static final RpcMethod CANCEL_JOB = new RpcMethod("Coordinator", "cancelJob");

    /** Triggers a savepoint and stops the job. */
    public static final RpcMethod SAVEPOINT_JOB = new RpcMethod("Coordinator", "savePointJob");

    /** Reads the runtime DAG of one job. */
    public static final RpcMethod JOB_INFO = new RpcMethod("Coordinator", "jobInfo");

    /** Reads the latest checkpoint data of one job. */
    public static final RpcMethod JOB_CHECKPOINT_DATA =
            new RpcMethod("Coordinator", "jobCheckpointData");

    /** Reads the checkpoint overview of one job. */
    public static final RpcMethod CHECKPOINT_OVERVIEW =
            new RpcMethod("Coordinator", "checkpointOverview");

    /** Reads the checkpoint history of one pipeline. */
    public static final RpcMethod CHECKPOINT_HISTORY =
            new RpcMethod("Coordinator", "checkpointHistory");

    /** Allocates the identity of the next job. */
    public static final RpcMethod NEW_JOB_ID = new RpcMethod("Coordinator", "newJobId");

    /** Stores one connector jar on the coordinator and distributes it to the workers. */
    public static final RpcMethod UPLOAD_CONNECTOR_JAR =
            new RpcMethod("Coordinator", "uploadConnectorJar");

    private static final int MAGIC = 0x53544331;
    private static final int FORMAT_VERSION = 1;

    /** Upper bound of one byte array field, guarding against a corrupt length prefix. */
    private static final int MAX_FRAME_LENGTH = 512 * 1024 * 1024;

    private CoordinatorClientProtocol() {}

    /**
     * Encodes a job status request.
     *
     * @param jobId job identity
     * @return frame bytes
     */
    public static byte[] encodeJobStatusRequest(long jobId) {
        return encodeJobIdRequest(jobId);
    }

    /**
     * Decodes a job status request.
     *
     * @param payload frame bytes produced by {@link #encodeJobStatusRequest}
     * @return job identity
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static long decodeJobStatusRequest(byte[] payload) {
        return decodeJobIdRequest(payload);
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

    /**
     * Encodes a job detail request.
     *
     * @param jobId job identity
     * @return frame bytes
     */
    public static byte[] encodeJobDetailStatusRequest(long jobId) {
        return encodeJobIdRequest(jobId);
    }

    /**
     * Decodes a job detail request.
     *
     * @param payload frame bytes produced by {@link #encodeJobDetailStatusRequest}
     * @return job identity
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static long decodeJobDetailStatusRequest(byte[] payload) {
        return decodeJobIdRequest(payload);
    }

    /** @return frame bytes of a request that carries no field */
    public static byte[] encodeEmptyRequest() {
        return toBytes(CoordinatorClientProtocol::writeHeader);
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

    /** @return frame bytes of a response that carries no field */
    public static byte[] encodeEmptyResponse() {
        return toBytes(CoordinatorClientProtocol::writeHeader);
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

    /**
     * Encodes a job submission.
     *
     * @param jobId job identity, allocated by the client before submission
     * @param jobImmutableInformation job description in the active control plane's payload format
     * @param startWithSavePoint whether the job restores from a savepoint
     * @return frame bytes
     */
    public static byte[] encodeSubmitJobRequest(
            long jobId, byte[] jobImmutableInformation, boolean startWithSavePoint) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                    out.writeBoolean(startWithSavePoint);
                    writeBytes(out, jobImmutableInformation);
                });
    }

    /**
     * Decodes a job submission.
     *
     * @param payload frame bytes produced by {@link #encodeSubmitJobRequest}
     * @return the decoded submission
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static SubmitJobRequest decodeSubmitJobRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    long jobId = in.readLong();
                    boolean startWithSavePoint = in.readBoolean();
                    return new SubmitJobRequest(jobId, readBytes(in), startWithSavePoint);
                });
    }

    /**
     * Encodes a request that names one job.
     *
     * @param jobId job identity
     * @return frame bytes
     */
    public static byte[] encodeJobIdRequest(long jobId) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                });
    }

    /**
     * Decodes a request that names one job.
     *
     * @param payload frame bytes produced by {@link #encodeJobIdRequest}
     * @return job identity
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static long decodeJobIdRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return in.readLong();
                });
    }

    /**
     * Encodes a job cancellation request.
     *
     * @param jobId job identity
     * @param force whether the job is stopped without waiting for a checkpoint
     * @return frame bytes
     */
    public static byte[] encodeCancelJobRequest(long jobId, boolean force) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                    out.writeBoolean(force);
                });
    }

    /**
     * Decodes a job cancellation request.
     *
     * @param payload frame bytes produced by {@link #encodeCancelJobRequest}
     * @return the decoded cancellation
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static CancelJobRequest decodeCancelJobRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    long jobId = in.readLong();
                    boolean force = in.readBoolean();
                    return new CancelJobRequest(jobId, force);
                });
    }

    /**
     * Encodes a job result response.
     *
     * @param jobResult terminal result of the job
     * @return frame bytes
     */
    public static byte[] encodeJobResultResponse(JobResult jobResult) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeSerialized(out, jobResult);
                });
    }

    /**
     * Decodes a job result response.
     *
     * @param payload frame bytes produced by {@link #encodeJobResultResponse}
     * @return the terminal result of the job
     * @throws ClusterException when the frame is malformed, of another version or carries an
     *     unreadable result
     */
    public static JobResult decodeJobResultResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return (JobResult) readSerialized(in);
                });
    }

    /**
     * Encodes the runtime DAG of one job.
     *
     * @param jobDAGInfo runtime DAG information
     * @return frame bytes
     */
    public static byte[] encodeJobInfoResponse(JobDAGInfo jobDAGInfo) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeSerialized(out, jobDAGInfo);
                });
    }

    /**
     * Decodes the runtime DAG of one job.
     *
     * @param payload frame bytes produced by {@link #encodeJobInfoResponse}
     * @return runtime DAG information
     * @throws ClusterException when the frame is malformed or carries an unreadable DAG
     */
    public static JobDAGInfo decodeJobInfoResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return (JobDAGInfo) readSerialized(in);
                });
    }

    /**
     * Encodes a checkpoint data request.
     *
     * @param jobId job identity
     * @param restoreModeCode restore mode code used to filter checkpoint types
     * @return frame bytes
     */
    public static byte[] encodeJobCheckpointDataRequest(long jobId, int restoreModeCode) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                    out.writeInt(restoreModeCode);
                });
    }

    /**
     * Decodes a checkpoint data request.
     *
     * @param payload frame bytes produced by {@link #encodeJobCheckpointDataRequest}
     * @return the decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static JobCheckpointDataRequest decodeJobCheckpointDataRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    long jobId = in.readLong();
                    int restoreModeCode = in.readInt();
                    return new JobCheckpointDataRequest(jobId, restoreModeCode);
                });
    }

    /**
     * Encodes checkpoint data response.
     *
     * @param data checkpoint data per pipeline, may be {@code null}
     * @return frame bytes
     */
    public static byte[] encodeJobCheckpointDataResponse(List<JobPipelineCheckpointData> data) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeSerialized(out, data);
                });
    }

    /**
     * Decodes checkpoint data response.
     *
     * @param payload frame bytes produced by {@link #encodeJobCheckpointDataResponse}
     * @return checkpoint data per pipeline, possibly {@code null}
     * @throws ClusterException when the frame is malformed or carries unreadable data
     */
    @SuppressWarnings("unchecked")
    public static List<JobPipelineCheckpointData> decodeJobCheckpointDataResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return (List<JobPipelineCheckpointData>) readSerialized(in);
                });
    }

    /**
     * Encodes a checkpoint overview response.
     *
     * @param overview checkpoint overview, may be {@code null}
     * @return frame bytes
     */
    public static byte[] encodeCheckpointOverviewResponse(CheckpointOverview overview) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeSerialized(out, overview);
                });
    }

    /**
     * Decodes a checkpoint overview response.
     *
     * @param payload frame bytes produced by {@link #encodeCheckpointOverviewResponse}
     * @return checkpoint overview, possibly {@code null}
     * @throws ClusterException when the frame is malformed or carries an unreadable overview
     */
    public static CheckpointOverview decodeCheckpointOverviewResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return (CheckpointOverview) readSerialized(in);
                });
    }

    /**
     * Encodes a checkpoint history request.
     *
     * @param jobId job identity
     * @param pipelineId pipeline identity, {@code -1} for every pipeline
     * @param limit maximum number of entries
     * @param statusOrdinal checkpoint status ordinal, {@code -1} for every status
     * @return frame bytes
     */
    public static byte[] encodeCheckpointHistoryRequest(
            long jobId, int pipelineId, int limit, int statusOrdinal) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                    out.writeInt(pipelineId);
                    out.writeInt(limit);
                    out.writeInt(statusOrdinal);
                });
    }

    /**
     * Decodes a checkpoint history request.
     *
     * @param payload frame bytes produced by {@link #encodeCheckpointHistoryRequest}
     * @return the decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static CheckpointHistoryRequest decodeCheckpointHistoryRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    long jobId = in.readLong();
                    int pipelineId = in.readInt();
                    int limit = in.readInt();
                    int statusOrdinal = in.readInt();
                    return new CheckpointHistoryRequest(jobId, pipelineId, limit, statusOrdinal);
                });
    }

    /**
     * Encodes checkpoint history response.
     *
     * @param history history entries, may be {@code null}
     * @return frame bytes
     */
    public static byte[] encodeCheckpointHistoryResponse(List<CheckpointHistoryEntry> history) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeSerialized(out, history);
                });
    }

    /**
     * Decodes checkpoint history response.
     *
     * @param payload frame bytes produced by {@link #encodeCheckpointHistoryResponse}
     * @return history entries, possibly {@code null}
     * @throws ClusterException when the frame is malformed or carries unreadable entries
     */
    @SuppressWarnings("unchecked")
    public static List<CheckpointHistoryEntry> decodeCheckpointHistoryResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return (List<CheckpointHistoryEntry>) readSerialized(in);
                });
    }

    /**
     * Encodes a new job id response.
     *
     * @param jobId allocated job id
     * @return frame bytes
     */
    public static byte[] encodeNewJobIdResponse(long jobId) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                });
    }

    /**
     * Decodes a new job id response.
     *
     * @param payload frame bytes produced by {@link #encodeNewJobIdResponse}
     * @return allocated job id
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static long decodeNewJobIdResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return in.readLong();
                });
    }

    /**
     * Encodes an upload of one connector jar.
     *
     * @param jobId job the jar belongs to
     * @param connectorJar jar package
     * @return frame bytes
     */
    public static byte[] encodeUploadConnectorJarRequest(long jobId, ConnectorJar connectorJar) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                    writeBytes(out, connectorJar.getConnectorJarID());
                    out.writeInt(connectorJar.getType().ordinal());
                    writeBytes(out, connectorJar.getData());
                    writeString(out, connectorJar.getFileName());
                });
    }

    /**
     * Decodes an upload of one connector jar.
     *
     * @param payload frame bytes produced by {@link #encodeUploadConnectorJarRequest}
     * @return the upload request
     * @throws ClusterException when the frame is malformed or names an unknown jar type
     */
    public static UploadConnectorJarRequest decodeUploadConnectorJarRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    long jobId = in.readLong();
                    byte[] jarId = readBytes(in);
                    ConnectorJarType[] types = ConnectorJarType.values();
                    int typeOrdinal = in.readInt();
                    if (typeOrdinal < 0 || typeOrdinal >= types.length) {
                        throw new ClusterException(
                                "Unknown connector jar type ordinal " + typeOrdinal);
                    }
                    byte[] data = readBytes(in);
                    String fileName = readString(in);
                    ConnectorJar jar =
                            jarId == null
                                    ? ConnectorJar.createConnectorJar(
                                            types[typeOrdinal], data, fileName)
                                    : ConnectorJar.createConnectorJar(
                                            jarId, types[typeOrdinal], data, fileName);
                    return new UploadConnectorJarRequest(jobId, jar);
                });
    }

    /**
     * Encodes the identity assigned to an uploaded connector jar.
     *
     * @param identifier identity assigned by the coordinator
     * @return frame bytes
     */
    public static byte[] encodeUploadConnectorJarResponse(ConnectorJarIdentifier identifier) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeBytes(out, identifier.getConnectorJarID());
                    out.writeInt(identifier.getType().ordinal());
                    writeString(out, identifier.getFileName());
                    writeString(out, identifier.getStoragePath());
                });
    }

    /**
     * Decodes the identity assigned to an uploaded connector jar.
     *
     * @param payload frame bytes produced by {@link #encodeUploadConnectorJarResponse}
     * @return identity assigned by the coordinator
     * @throws ClusterException when the frame is malformed or names an unknown jar type
     */
    public static ConnectorJarIdentifier decodeUploadConnectorJarResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    byte[] jarId = readBytes(in);
                    ConnectorJarType[] types = ConnectorJarType.values();
                    int typeOrdinal = in.readInt();
                    if (typeOrdinal < 0 || typeOrdinal >= types.length) {
                        throw new ClusterException(
                                "Unknown connector jar type ordinal " + typeOrdinal);
                    }
                    return ConnectorJarIdentifier.of(
                            jarId, types[typeOrdinal], readString(in), readString(in));
                });
    }

    /** A connector jar upload decoded from its frame. */
    public static final class UploadConnectorJarRequest {
        private final long jobId;
        private final ConnectorJar connectorJar;

        public UploadConnectorJarRequest(long jobId, ConnectorJar connectorJar) {
            this.jobId = jobId;
            this.connectorJar = connectorJar;
        }

        public long getJobId() {
            return jobId;
        }

        public ConnectorJar getConnectorJar() {
            return connectorJar;
        }
    }

    /** A job submission decoded from its frame. */
    public static final class SubmitJobRequest {
        private final long jobId;
        private final byte[] jobImmutableInformation;
        private final boolean startWithSavePoint;

        public SubmitJobRequest(
                long jobId, byte[] jobImmutableInformation, boolean startWithSavePoint) {
            this.jobId = jobId;
            this.jobImmutableInformation = jobImmutableInformation;
            this.startWithSavePoint = startWithSavePoint;
        }

        public long getJobId() {
            return jobId;
        }

        public byte[] getJobImmutableInformation() {
            return jobImmutableInformation;
        }

        public boolean isStartWithSavePoint() {
            return startWithSavePoint;
        }
    }

    /** A job cancellation decoded from its frame. */
    public static final class CancelJobRequest {
        private final long jobId;
        private final boolean force;

        public CancelJobRequest(long jobId, boolean force) {
            this.jobId = jobId;
            this.force = force;
        }

        public long getJobId() {
            return jobId;
        }

        public boolean isForce() {
            return force;
        }
    }

    /** A checkpoint data request decoded from its frame. */
    public static final class JobCheckpointDataRequest {
        private final long jobId;
        private final int restoreModeCode;

        public JobCheckpointDataRequest(long jobId, int restoreModeCode) {
            this.jobId = jobId;
            this.restoreModeCode = restoreModeCode;
        }

        public long getJobId() {
            return jobId;
        }

        public int getRestoreModeCode() {
            return restoreModeCode;
        }
    }

    /** A checkpoint history request decoded from its frame. */
    public static final class CheckpointHistoryRequest {
        private final long jobId;
        private final int pipelineId;
        private final int limit;
        private final int statusOrdinal;

        public CheckpointHistoryRequest(long jobId, int pipelineId, int limit, int statusOrdinal) {
            this.jobId = jobId;
            this.pipelineId = pipelineId;
            this.limit = limit;
            this.statusOrdinal = statusOrdinal;
        }

        public long getJobId() {
            return jobId;
        }

        public int getPipelineId() {
            return pipelineId;
        }

        public int getLimit() {
            return limit;
        }

        public int getStatusOrdinal() {
            return statusOrdinal;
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

    private static void writeBytes(DataOutputStream out, byte[] value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(value.length);
        out.write(value);
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            return null;
        }
        if (length > MAX_FRAME_LENGTH) {
            throw new ClusterException(
                    "Malformed coordinator frame: byte array of "
                            + length
                            + " bytes exceeds the maximum of "
                            + MAX_FRAME_LENGTH);
        }
        byte[] value = new byte[length];
        in.readFully(value);
        return value;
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
            throw new ClusterException("Unable to encode a coordinator frame", e);
        }
        return buffer.toByteArray();
    }

    private static <T> T fromBytes(byte[] payload, Reader<T> reader) {
        try (DataInputStream in =
                new DataInputStream(
                        new ByteArrayInputStream(payload == null ? new byte[0] : payload))) {
            return reader.read(in);
        } catch (IOException e) {
            throw new ClusterException("Unable to decode a coordinator frame", e);
        }
    }

    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    private interface Reader<T> {
        T read(DataInputStream in) throws IOException;
    }
}
