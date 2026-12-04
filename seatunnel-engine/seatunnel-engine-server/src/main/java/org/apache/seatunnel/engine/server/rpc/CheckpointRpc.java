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
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/**
 * Wire format of the checkpoint control surface served by the coordinator.
 *
 * <p>These methods used to be implemented inside Hazelcast {@code Operation} classes. The bodies
 * now live in {@link CheckpointRpcService} and speak {@link RpcMethod} plus a versioned frame, so
 * the Hazelcast envelope and the quorum transport call the same handler.
 */
@Experimental
public final class CheckpointRpc {

    /** Tells the checkpoint manager that an idle reader can be closed. */
    public static final RpcMethod CLOSE_IDLE_READER =
            new RpcMethod("Checkpoint", "closeIdleReader");

    /** Tells the checkpoint manager that the last task of a pipeline reached its final barrier. */
    public static final RpcMethod LAST_CHECKPOINT_NOTIFY =
            new RpcMethod("Checkpoint", "lastCheckpointNotify");

    /** Schedules a schema change before the next checkpoint. */
    public static final RpcMethod SCHEMA_CHANGE_BEFORE =
            new RpcMethod("Checkpoint", "schemaChangeBefore");

    /** Schedules a schema change after the next checkpoint. */
    public static final RpcMethod SCHEMA_CHANGE_AFTER =
            new RpcMethod("Checkpoint", "schemaChangeAfter");

    private static final int MAGIC = 0x53544350;
    private static final int FORMAT_VERSION = 1;

    private CheckpointRpc() {}

    /**
     * Encodes a request that names one job and one task.
     *
     * @param jobId job the task belongs to
     * @param taskLocation task to address
     * @return frame bytes
     */
    public static byte[] encodeJobTaskRequest(long jobId, TaskLocation taskLocation) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                    writeTaskLocation(out, taskLocation);
                });
    }

    /**
     * Decodes a request that names one job and one task.
     *
     * @param payload frame bytes produced by {@link #encodeJobTaskRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static JobTaskRequest decodeJobTaskRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    long jobId = in.readLong();
                    return new JobTaskRequest(jobId, readTaskLocation(in));
                });
    }

    /**
     * Encodes a request that names one task.
     *
     * @param taskLocation task to address
     * @return frame bytes
     */
    public static byte[] encodeTaskLocationRequest(TaskLocation taskLocation) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, taskLocation);
                });
    }

    /**
     * Decodes a request that names one task.
     *
     * @param payload frame bytes produced by {@link #encodeTaskLocationRequest}
     * @return task to address
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static TaskLocation decodeTaskLocationRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return readTaskLocation(in);
                });
    }

    /** @return frame bytes of a response that carries no field */
    public static byte[] encodeEmptyResponse() {
        return toBytes(CheckpointRpc::writeHeader);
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

    /** Decoded request that names one job and one task. */
    public static final class JobTaskRequest {

        private final long jobId;
        private final TaskLocation taskLocation;

        private JobTaskRequest(long jobId, TaskLocation taskLocation) {
            this.jobId = jobId;
            this.taskLocation = taskLocation;
        }

        /**
         * Returns the job the task belongs to.
         *
         * @return job identity
         */
        public long getJobId() {
            return jobId;
        }

        /**
         * Returns the task to address.
         *
         * @return task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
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
                    "Not a SeaTunnel checkpoint frame: expected magic 0x"
                            + Integer.toHexString(MAGIC)
                            + " but found 0x"
                            + Integer.toHexString(magic));
        }
        int version = in.readByte() & 0xFF;
        if (version != FORMAT_VERSION) {
            throw new ClusterException(
                    "Unsupported checkpoint frame version "
                            + version
                            + "; this node speaks version "
                            + FORMAT_VERSION);
        }
    }

    private static void writeTaskLocation(DataOutputStream out, TaskLocation location)
            throws IOException {
        TaskGroupLocation group = location.getTaskGroupLocation();
        out.writeLong(group.getJobId());
        out.writeInt(group.getPipelineId());
        out.writeLong(group.getTaskGroupId());
        out.writeLong(location.getTaskID());
        out.writeInt(location.getTaskIndex());
    }

    private static TaskLocation readTaskLocation(DataInputStream in) throws IOException {
        TaskGroupLocation group = new TaskGroupLocation(in.readLong(), in.readInt(), in.readLong());
        long taskId = in.readLong();
        int index = in.readInt();
        TaskLocation location = new TaskLocation();
        location.setTaskGroupLocation(group);
        location.setTaskID(taskId);
        location.setTaskIndex(index);
        return location;
    }

    private static byte[] toBytes(Writer writer) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(64);
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            writer.write(out);
        } catch (IOException e) {
            throw new ClusterException("Failed to encode a checkpoint frame", e);
        }
        return buffer.toByteArray();
    }

    private static <T> T fromBytes(byte[] payload, Reader<T> reader) {
        if (payload == null) {
            throw new ClusterException("Checkpoint frame must not be null");
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            return reader.read(in);
        } catch (IOException e) {
            throw new ClusterException("Malformed checkpoint frame", e);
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
