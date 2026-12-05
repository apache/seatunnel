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
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ProtocolException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Wire identifiers and typed field encodings for worker, source, sink and checkpoint messages. */
public final class WorkerCommandProtocol {
    public static final int MAGIC = 0x5a574b52;
    /** A task identity contains job, group and task ids, a pipeline id and a subtask index. */
    public static final int TASK_IDENTITY_BYTES = 3 * Long.BYTES + 2 * Integer.BYTES;

    private WorkerCommandProtocol() {}

    /** Stable command identifiers used by both the request and its reply. */
    public enum Command {
        ADDRESS(1),
        TASK_STATUS(2),
        ACK_CHECKPOINT(3),
        LAST_CHECKPOINT(4),
        CLOSE_IDLE(5),
        SCHEMA_BEFORE(6),
        SCHEMA_AFTER(7),
        DELIVER_BARRIER(8),
        ASSIGN_SPLITS(9),
        ENUMERATOR_EVENT(10),
        READER_FINISHED(11),
        REGISTER_READER(12),
        REQUEST_SPLIT(13),
        READER_EVENT(14),
        RESTORE_SPLITS(15),
        REGISTER_WRITER(16),
        PREPARE_COMMIT(17),
        START(18),
        RESTORE(19),
        TRIGGER(20),
        COMPLETE(21),
        END(22),
        CHECKPOINT_ERROR(23),
        READ_METRICS(24),
        EXECUTION_STATE(25),
        REPORT_METRICS(26),
        TASK_ENDED(27),
        ERROR_COUNTER_INITIALIZE(28),
        ERROR_COUNTER_GET(29),
        ERROR_COUNTER_ADD(30),
        ERROR_COUNTER_SET(31),
        ERROR_COUNTER_REMOVE(32);

        public final int id;

        Command(int id) {
            this.id = id;
        }

        public static Command fromId(int id) throws ProtocolException {
            for (Command command : values()) {
                if (command.id == id) {
                    return command;
                }
            }
            throw new ProtocolException("Unknown worker command " + id);
        }
    }

    /** Writes the V1 job ID (i64), pipeline ID (i32) and task-group ID (i64), in order. */
    public static void writeGroup(DataOutputStream out, TaskGroupLocation group)
            throws IOException {
        out.writeLong(group.getJobId());
        out.writeInt(group.getPipelineId());
        out.writeLong(group.getTaskGroupId());
    }

    /** Reads the group identity shared by scheduling and worker commands. */
    public static TaskGroupLocation readGroup(DataInputStream in) throws IOException {
        return new TaskGroupLocation(in.readLong(), in.readInt(), in.readLong());
    }

    public static void writeTask(DataOutputStream out, TaskLocation task) throws IOException {
        writeGroup(out, task.getTaskGroupLocation());
        out.writeLong(task.getTaskID());
        out.writeInt(task.getTaskIndex());
    }

    public static TaskLocation readTask(DataInputStream in) throws IOException {
        TaskGroupLocation group = readGroup(in);
        long id = in.readLong();
        TaskLocation task = new TaskLocation(group, 0, in.readInt());
        task.setTaskID(id);
        return task;
    }

    /** Writes the advertised host in Java modified UTF-8 followed by the 32-bit port. */
    public static void writeEndpoint(DataOutputStream out, MemberEndpoint endpoint)
            throws IOException {
        out.writeUTF(endpoint.getHost());
        out.writeInt(endpoint.getPort());
    }

    /** Reads an advertised member endpoint without resolving the host. */
    public static MemberEndpoint readEndpoint(DataInputStream in) throws IOException {
        String host = in.readUTF();
        int port = in.readInt();
        if (host.isEmpty() || port <= 0 || port > 65535) {
            throw new ProtocolException("Invalid worker endpoint");
        }
        return new MemberEndpoint(host, port);
    }

    /** Reads a count only if the remaining frame can contain that many minimally sized elements. */
    public static int readCount(DataInputStream in, int minimumSize) throws IOException {
        int size = in.readInt();
        if (size < 0 || size > in.available() / minimumSize) {
            throw new ProtocolException("Invalid worker RPC collection size " + size);
        }
        return size;
    }

    public static void writeBlobs(DataOutputStream out, List<byte[]> blobs) throws IOException {
        out.writeInt(blobs.size());
        for (byte[] blob : blobs) {
            MemberRpcFrame.writeBytes(out, blob);
        }
    }

    public static List<byte[]> readBlobs(DataInputStream in) throws IOException {
        int count = readCount(in, Integer.BYTES);
        List<byte[]> blobs = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            blobs.add(MemberRpcFrame.readBytes(in));
        }
        return blobs;
    }

    public static void writeStates(DataOutputStream out, List<ActionSubtaskState> states)
            throws IOException {
        out.writeBoolean(states != null);
        if (states != null) {
            out.writeInt(states.size());
            for (ActionSubtaskState state : states) {
                out.writeUTF(state.getStateKey().getName());
                out.writeInt(state.getIndex());
                out.writeBoolean(state.getState() != null);
                if (state.getState() != null) {
                    writeBlobs(out, state.getState());
                }
            }
        }
    }

    public static List<ActionSubtaskState> readStates(DataInputStream in) throws IOException {
        if (!in.readBoolean()) {
            return null;
        }
        // Even an absent state needs a UTF key length, subtask index and presence flag.
        int count = readCount(in, Short.BYTES + Integer.BYTES + 1);
        List<ActionSubtaskState> result = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            result.add(
                    new ActionSubtaskState(
                            new ActionStateKey(in.readUTF()),
                            in.readInt(),
                            in.readBoolean() ? readBlobs(in) : null));
        }
        return result;
    }

    public static void writeBarrier(DataOutputStream out, CheckpointBarrier barrier)
            throws IOException {
        out.writeLong(barrier.getId());
        out.writeLong(barrier.getTimestamp());
        out.writeUTF(barrier.getCheckpointType().getName());
        writeTasks(out, barrier.getPrepareCloseTasks());
        writeTasks(out, barrier.getClosedTasks());
    }

    public static CheckpointBarrier readBarrier(DataInputStream in) throws IOException {
        return new CheckpointBarrier(
                in.readLong(),
                in.readLong(),
                CheckpointType.fromName(in.readUTF()),
                readTasks(in),
                readTasks(in));
    }

    private static void writeTasks(DataOutputStream out, Collection<TaskLocation> tasks)
            throws IOException {
        out.writeInt(tasks.size());
        for (TaskLocation task : tasks) {
            writeTask(out, task);
        }
    }

    private static Set<TaskLocation> readTasks(DataInputStream in) throws IOException {
        int count = readCount(in, TASK_IDENTITY_BYTES);
        Set<TaskLocation> result = new HashSet<>();
        for (int i = 0; i < count; i++) {
            result.add(readTask(in));
        }
        return result;
    }
}
