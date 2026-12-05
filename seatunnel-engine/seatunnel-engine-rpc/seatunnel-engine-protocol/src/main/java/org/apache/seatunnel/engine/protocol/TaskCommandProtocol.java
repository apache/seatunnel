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

import java.net.ProtocolException;
import java.nio.ByteBuffer;

/**
 * Version-one member task commands. The fixed-width network-order frame starts with ASCII {@code
 * ZTCM}, a two-byte version and a two-byte command ID. These are followed by the job ID (i64),
 * pipeline ID (i32), task-group ID (i64), task ID (i64), parallelism index (i32), and a
 * command-specific argument (i64). The carrier acknowledges successful execution or propagates a
 * failure. All signed identifiers are preserved exactly as supplied by the runtime.
 */
public final class TaskCommandProtocol {
    /** Length of one complete command, including its header. */
    public static final int FRAME_SIZE = 48;

    private static final int MAGIC = 0x5a54434d;
    private static final short VERSION = 1;

    private TaskCommandProtocol() {}

    /** Stable command IDs. Values are independent of Java enum order. */
    public enum Command {
        /** Start a restored worker task. Argument must be zero. */
        START_TASK(1),
        /** Notify a worker of successful checkpoint completion. Argument is the checkpoint ID. */
        CHECKPOINT_COMPLETE(2),
        /** Notify a worker that checkpoint finalization ended. Argument is the checkpoint ID. */
        CHECKPOINT_END(3),
        /** Tell the coordinator that a source task is ready to close. Argument is the job ID. */
        READY_TO_CLOSE(4),
        /** Tell the coordinator that an idle reader is ready to close. Argument is the job ID. */
        CLOSE_IDLE_READER(5);

        private final short id;

        Command(int id) {
            this.id = (short) id;
        }
    }

    /** Immutable view of a validated command and its addressing fields. */
    public static final class Request {
        public final Command command;
        public final long jobId;
        public final int pipelineId;
        public final long groupId;
        public final long taskId;
        public final int index;
        public final long argument;

        private Request(Command command, ByteBuffer body) {
            this.command = command;
            this.jobId = body.getLong();
            this.pipelineId = body.getInt();
            this.groupId = body.getLong();
            this.taskId = body.getLong();
            this.index = body.getInt();
            this.argument = body.getLong();
        }
    }

    /**
     * Encodes a command for a peer that has advertised this exact version.
     *
     * @param command operation to perform
     * @param jobId owning job identifier
     * @param pipelineId pipeline identifier within the job
     * @param groupId group identifier within the pipeline
     * @param taskId full task identifier within the group
     * @param index parallelism index as recorded by the worker
     * @param argument zero for start, checkpoint ID for completion/end, job ID for source close
     * @return newly allocated network-order frame
     */
    public static byte[] encode(
            Command command,
            long jobId,
            int pipelineId,
            long groupId,
            long taskId,
            int index,
            long argument) {
        if (command == Command.START_TASK && argument != 0) {
            throw new IllegalArgumentException("Unexpected argument for START_TASK");
        }
        return ByteBuffer.allocate(FRAME_SIZE)
                .putInt(MAGIC)
                .putShort(VERSION)
                .putShort(command.id)
                .putLong(jobId)
                .putInt(pipelineId)
                .putLong(groupId)
                .putLong(taskId)
                .putInt(index)
                .putLong(argument)
                .array();
    }

    /**
     * Validates framing and command-specific fields before any engine state can be changed.
     *
     * @param frame one complete command
     * @return the decoded request
     * @throws ProtocolException when the version, command, payload length, or argument is invalid
     */
    public static Request decode(byte[] frame) throws ProtocolException {
        if (frame == null || frame.length != FRAME_SIZE) {
            throw new ProtocolException("Invalid task command frame length");
        }
        ByteBuffer bytes = ByteBuffer.wrap(frame);
        if (bytes.getInt() != MAGIC || bytes.getShort() != VERSION) {
            throw new ProtocolException("Unknown task command protocol");
        }
        short id = bytes.getShort();
        for (Command command : Command.values()) {
            if (command.id == id) {
                Request request = new Request(command, bytes);
                if (command == Command.START_TASK && request.argument != 0) {
                    throw new ProtocolException("Unexpected argument for START_TASK");
                }
                return request;
            }
        }
        throw new ProtocolException("Unknown task command ID " + id);
    }
}
