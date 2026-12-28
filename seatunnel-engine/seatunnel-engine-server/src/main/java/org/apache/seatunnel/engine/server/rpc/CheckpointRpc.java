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
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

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

    /** Tells a task that a checkpoint ended. */
    public static final RpcMethod CHECKPOINT_END = new RpcMethod("Checkpoint", "checkpointEnd");

    /** Tells a task whether a checkpoint completed or was aborted. */
    public static final RpcMethod CHECKPOINT_FINISHED =
            new RpcMethod("Checkpoint", "checkpointFinished");

    /** Reports a checkpoint failure of a task to the coordinator. */
    public static final RpcMethod CHECKPOINT_ERROR_REPORT =
            new RpcMethod("Checkpoint", "checkpointErrorReport");

    /** Reports the task state machine status of a task to the coordinator. */
    public static final RpcMethod TASK_REPORT_STATUS =
            new RpcMethod("Checkpoint", "taskReportStatus");

    /** Reports a checkpoint acknowledgement with the state snapshot of one task. */
    public static final RpcMethod TASK_ACKNOWLEDGE = new RpcMethod("Checkpoint", "taskAcknowledge");

    /** Delivers a checkpoint barrier to one task. */
    public static final RpcMethod TRIGGER_BARRIER = new RpcMethod("Checkpoint", "triggerBarrier");

    /** Prepares a sink commit on the aggregated committer task of a checkpoint. */
    public static final RpcMethod SINK_PREPARE_COMMIT =
            new RpcMethod("Checkpoint", "sinkPrepareCommit");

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

    /**
     * Encodes a request that carries one task and one checkpoint.
     *
     * @param taskLocation task to address
     * @param checkpointId checkpoint identity
     * @param successful whether the checkpoint completed
     * @return frame bytes
     */
    public static byte[] encodeTaskCheckpointRequest(
            TaskLocation taskLocation, long checkpointId, boolean successful) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, taskLocation);
                    out.writeLong(checkpointId);
                    out.writeBoolean(successful);
                });
    }

    /**
     * Decodes a request that carries one task and one checkpoint.
     *
     * @param payload frame bytes produced by {@link #encodeTaskCheckpointRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static TaskCheckpointRequest decodeTaskCheckpointRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation location = readTaskLocation(in);
                    return new TaskCheckpointRequest(location, in.readLong(), in.readBoolean());
                });
    }

    /**
     * Encodes a checkpoint failure report of one task.
     *
     * @param taskLocation task that failed
     * @param errorMsg failure message
     * @return frame bytes
     */
    public static byte[] encodeCheckpointErrorRequest(TaskLocation taskLocation, String errorMsg) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, taskLocation);
                    writeString(out, errorMsg);
                });
    }

    /**
     * Decodes a checkpoint failure report.
     *
     * @param payload frame bytes produced by {@link #encodeCheckpointErrorRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static CheckpointErrorRequest decodeCheckpointErrorRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation location = readTaskLocation(in);
                    return new CheckpointErrorRequest(location, readString(in));
                });
    }

    /**
     * Encodes a task state status report.
     *
     * @param taskLocation task that reported its state
     * @param status state machine status
     * @return frame bytes
     */
    public static byte[] encodeTaskStatusRequest(
            TaskLocation taskLocation, SeaTunnelTaskState status) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, taskLocation);
                    out.writeInt(status.ordinal());
                });
    }

    /**
     * Decodes a task state status report.
     *
     * @param payload frame bytes produced by {@link #encodeTaskStatusRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed, of another version or reports an
     *     unknown status
     */
    public static TaskStatusRequest decodeTaskStatusRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation location = readTaskLocation(in);
                    SeaTunnelTaskState[] states = SeaTunnelTaskState.values();
                    int ordinal = in.readInt();
                    if (ordinal < 0 || ordinal >= states.length) {
                        throw new ClusterException("Unknown task state ordinal " + ordinal);
                    }
                    return new TaskStatusRequest(location, states[ordinal]);
                });
    }

    /**
     * Encodes a checkpoint acknowledgement of one task.
     *
     * @param taskLocation task that acknowledged the checkpoint
     * @param barrier barrier that reached the task
     * @param states state snapshot of every action of the task
     * @return frame bytes
     */
    public static byte[] encodeTaskAcknowledgeRequest(
            TaskLocation taskLocation, CheckpointBarrier barrier, List<ActionSubtaskState> states) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, taskLocation);
                    writeBarrier(out, barrier);
                    writeActionStates(out, states);
                });
    }

    /**
     * Decodes a checkpoint acknowledgement of one task.
     *
     * @param payload frame bytes produced by {@link #encodeTaskAcknowledgeRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed, of another version or reports an
     *     unknown checkpoint type
     */
    public static TaskAcknowledgeRequest decodeTaskAcknowledgeRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation location = readTaskLocation(in);
                    return new TaskAcknowledgeRequest(
                            location, readBarrier(in), readActionStates(in));
                });
    }

    /**
     * Encodes a barrier delivery to one task.
     *
     * @param taskLocation task to deliver the barrier to
     * @param barrier barrier to deliver
     * @return frame bytes
     * @throws ClusterException when the barrier is not a {@link CheckpointBarrier}
     */
    public static byte[] encodeTaskBarrierRequest(TaskLocation taskLocation, Barrier barrier) {
        CheckpointBarrier checkpointBarrier = toCheckpointBarrier(barrier);
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, taskLocation);
                    writeBarrier(out, checkpointBarrier);
                });
    }

    /**
     * Decodes a barrier delivery to one task.
     *
     * @param payload frame bytes produced by {@link #encodeTaskBarrierRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed, of another version or reports an
     *     unknown checkpoint type
     */
    public static TaskBarrierRequest decodeTaskBarrierRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation location = readTaskLocation(in);
                    return new TaskBarrierRequest(location, readBarrier(in));
                });
    }

    /**
     * Encodes a sink commit preparation for the aggregated committer task.
     *
     * @param taskLocation aggregated committer task of the checkpoint
     * @param barrier barrier the commit belongs to
     * @param commitInfos serialized commit information of the writer, may be {@code null}
     * @return frame bytes
     * @throws ClusterException when the barrier is not a {@link CheckpointBarrier}
     */
    public static byte[] encodeSinkPrepareCommitRequest(
            TaskLocation taskLocation, Barrier barrier, byte[] commitInfos) {
        CheckpointBarrier checkpointBarrier = toCheckpointBarrier(barrier);
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, taskLocation);
                    writeBarrier(out, checkpointBarrier);
                    writeBytes(out, commitInfos);
                });
    }

    /**
     * Decodes a sink commit preparation.
     *
     * @param payload frame bytes produced by {@link #encodeSinkPrepareCommitRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed, of another version or reports an
     *     unknown checkpoint type
     */
    public static SinkPrepareCommitRequest decodeSinkPrepareCommitRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation location = readTaskLocation(in);
                    return new SinkPrepareCommitRequest(location, readBarrier(in), readBytes(in));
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

    /** Decoded request that carries one task and one checkpoint. */
    public static final class TaskCheckpointRequest {

        private final TaskLocation taskLocation;
        private final long checkpointId;
        private final boolean successful;

        private TaskCheckpointRequest(
                TaskLocation taskLocation, long checkpointId, boolean successful) {
            this.taskLocation = taskLocation;
            this.checkpointId = checkpointId;
            this.successful = successful;
        }

        /**
         * Returns the task to address.
         *
         * @return task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the checkpoint identity.
         *
         * @return checkpoint id
         */
        public long getCheckpointId() {
            return checkpointId;
        }

        /**
         * Returns whether the checkpoint completed.
         *
         * @return whether the checkpoint succeeded
         */
        public boolean isSuccessful() {
            return successful;
        }
    }

    /** Decoded task state status report. */
    public static final class TaskStatusRequest {

        private final TaskLocation taskLocation;
        private final SeaTunnelTaskState status;

        private TaskStatusRequest(TaskLocation taskLocation, SeaTunnelTaskState status) {
            this.taskLocation = taskLocation;
            this.status = status;
        }

        /**
         * Returns the task that reported its state.
         *
         * @return task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the reported state.
         *
         * @return state machine status
         */
        public SeaTunnelTaskState getStatus() {
            return status;
        }
    }

    /** Decoded barrier delivery to one task. */
    public static final class TaskBarrierRequest {

        private final TaskLocation taskLocation;
        private final CheckpointBarrier barrier;

        private TaskBarrierRequest(TaskLocation taskLocation, CheckpointBarrier barrier) {
            this.taskLocation = taskLocation;
            this.barrier = barrier;
        }

        /**
         * Returns the task the barrier is delivered to.
         *
         * @return task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the barrier to deliver.
         *
         * @return checkpoint barrier
         */
        public CheckpointBarrier getBarrier() {
            return barrier;
        }
    }

    /** Decoded sink commit preparation. */
    public static final class SinkPrepareCommitRequest {

        private final TaskLocation taskLocation;
        private final CheckpointBarrier barrier;
        private final byte[] commitInfos;

        private SinkPrepareCommitRequest(
                TaskLocation taskLocation, CheckpointBarrier barrier, byte[] commitInfos) {
            this.taskLocation = taskLocation;
            this.barrier = barrier;
            this.commitInfos = commitInfos;
        }

        /**
         * Returns the aggregated committer task of the checkpoint.
         *
         * @return task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the barrier the commit belongs to.
         *
         * @return checkpoint barrier
         */
        public CheckpointBarrier getBarrier() {
            return barrier;
        }

        /**
         * Returns the serialized commit information of the writer.
         *
         * @return commit information bytes, {@code null} when the writer sent none
         */
        public byte[] getCommitInfos() {
            return commitInfos;
        }
    }

    /** Decoded checkpoint acknowledgement of one task. */
    public static final class TaskAcknowledgeRequest {

        private final TaskLocation taskLocation;
        private final CheckpointBarrier barrier;
        private final List<ActionSubtaskState> states;

        private TaskAcknowledgeRequest(
                TaskLocation taskLocation,
                CheckpointBarrier barrier,
                List<ActionSubtaskState> states) {
            this.taskLocation = taskLocation;
            this.barrier = barrier;
            this.states = states;
        }

        /**
         * Returns the task that acknowledged the checkpoint.
         *
         * @return task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the barrier that reached the task.
         *
         * @return checkpoint barrier
         */
        public CheckpointBarrier getBarrier() {
            return barrier;
        }

        /**
         * Returns the state snapshot of every action of the task.
         *
         * @return action subtask states, empty when the task had no state
         */
        public List<ActionSubtaskState> getStates() {
            return states;
        }
    }

    /** Decoded checkpoint failure report. */
    public static final class CheckpointErrorRequest {

        private final TaskLocation taskLocation;
        private final String errorMsg;

        private CheckpointErrorRequest(TaskLocation taskLocation, String errorMsg) {
            this.taskLocation = taskLocation;
            this.errorMsg = errorMsg;
        }

        /**
         * Returns the task that failed.
         *
         * @return task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the failure message.
         *
         * @return failure message
         */
        public String getErrorMsg() {
            return errorMsg;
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

    private static CheckpointBarrier toCheckpointBarrier(Barrier barrier) {
        if (!(barrier instanceof CheckpointBarrier)) {
            throw new ClusterException(
                    "Unsupported barrier implementation: "
                            + (barrier == null ? "null" : barrier.getClass().getName()));
        }
        return (CheckpointBarrier) barrier;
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
        byte[] value = new byte[length];
        in.readFully(value);
        return value;
    }

    private static void writeBarrier(DataOutputStream out, CheckpointBarrier barrier)
            throws IOException {
        out.writeLong(barrier.getId());
        out.writeLong(barrier.getTimestamp());
        out.writeInt(barrier.getCheckpointType().ordinal());
        writeTaskLocations(out, barrier.getPrepareCloseTasks());
        writeTaskLocations(out, barrier.getClosedTasks());
    }

    private static CheckpointBarrier readBarrier(DataInputStream in) throws IOException {
        long id = in.readLong();
        long timestamp = in.readLong();
        CheckpointType[] types = CheckpointType.values();
        int ordinal = in.readInt();
        if (ordinal < 0 || ordinal >= types.length) {
            throw new ClusterException("Unknown checkpoint type ordinal " + ordinal);
        }
        return new CheckpointBarrier(
                id, timestamp, types[ordinal], readTaskLocations(in), readTaskLocations(in));
    }

    private static void writeTaskLocations(DataOutputStream out, Set<TaskLocation> locations)
            throws IOException {
        if (locations == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(locations.size());
        for (TaskLocation location : locations) {
            writeTaskLocation(out, location);
        }
    }

    private static Set<TaskLocation> readTaskLocations(DataInputStream in) throws IOException {
        int count = in.readInt();
        if (count < 0) {
            return Collections.emptySet();
        }
        Set<TaskLocation> locations = new HashSet<>();
        for (int i = 0; i < count; i++) {
            locations.add(readTaskLocation(in));
        }
        return locations;
    }

    private static void writeActionStates(DataOutputStream out, List<ActionSubtaskState> states)
            throws IOException {
        if (states == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(states.size());
        for (ActionSubtaskState state : states) {
            if (state == null) {
                out.writeBoolean(false);
                continue;
            }
            out.writeBoolean(true);
            ActionStateKey key = state.getStateKey();
            writeString(out, key == null ? null : key.getName());
            out.writeInt(state.getIndex());
            writeByteArrays(out, state.getState());
        }
    }

    private static List<ActionSubtaskState> readActionStates(DataInputStream in)
            throws IOException {
        int count = in.readInt();
        if (count < 0) {
            return Collections.emptyList();
        }
        List<ActionSubtaskState> states = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (!in.readBoolean()) {
                states.add(null);
                continue;
            }
            String name = readString(in);
            int index = in.readInt();
            states.add(
                    new ActionSubtaskState(
                            name == null ? null : new ActionStateKey(name),
                            index,
                            readByteArrays(in)));
        }
        return states;
    }

    private static void writeByteArrays(DataOutputStream out, List<byte[]> values)
            throws IOException {
        if (values == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(values.size());
        for (byte[] value : values) {
            if (value == null) {
                out.writeInt(-1);
                continue;
            }
            out.writeInt(value.length);
            out.write(value);
        }
    }

    private static List<byte[]> readByteArrays(DataInputStream in) throws IOException {
        int count = in.readInt();
        if (count < 0) {
            return null;
        }
        List<byte[]> values = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int length = in.readInt();
            if (length < 0) {
                values.add(null);
                continue;
            }
            byte[] value = new byte[length];
            in.readFully(value);
            values.add(value);
        }
        return values;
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
