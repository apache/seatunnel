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

import java.net.InetSocketAddress;
import java.net.ProtocolException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

/**
 * Wire contract for read-only task-group requests between engine members. Every frame begins with
 * ASCII {@code ZTGR}, an unsigned 16-bit version and an unsigned 16-bit message ID, all in network
 * byte order. The carrier correlates a reply to the request. Unknown versions or message IDs and
 * trailing bytes are rejected before execution. Version one reserves IDs 1/2 for an execution probe
 * and 3/4 for address lookup. Existing IDs and field layouts must stay stable.
 */
public final class TaskGroupProtocol {
    /** Number of bytes in any version-one request, including its header. */
    public static final int REQUEST_SIZE = 28;

    private static final int MAGIC = 0x5a544752;
    private static final short VERSION = 1;
    private static final int HEADER = 8;
    private static final int MAX_HOST = 1024;

    private TaskGroupProtocol() {}

    /** Queries available to an engine member. Both operations read the current task-group state. */
    public enum Query {
        /** Ask a worker whether this task group has an active execution context. */
        IS_EXECUTING(1),
        /** Ask the coordinator for the execution address assigned to the group. */
        GET_ADDRESS(3);

        private final short id;

        Query(int id) {
            this.id = (short) id;
        }
    }

    /**
     * Immutable decoded request. The group is identified by the tuple of job, pipeline and group.
     */
    public static final class Request {
        /** Requested operation. */
        public final Query query;
        /** Job identifier, preserving all 64 bits from the runtime. */
        public final long jobId;
        /** Pipeline identifier within the job. */
        public final int pipelineId;
        /** Task-group identifier within the pipeline. */
        public final long groupId;

        private Request(Query query, long jobId, int pipelineId, long groupId) {
            this.query = query;
            this.jobId = jobId;
            this.pipelineId = pipelineId;
            this.groupId = groupId;
        }
    }

    /**
     * Encodes one read-only query without serializing engine implementation classes.
     *
     * @param query operation to execute
     * @param jobId job identifier
     * @param pipelineId pipeline identifier
     * @param groupId task-group identifier
     * @return a new fixed-length request
     */
    public static byte[] request(Query query, long jobId, int pipelineId, long groupId) {
        return frame(query.id, REQUEST_SIZE)
                .putLong(jobId)
                .putInt(pipelineId)
                .putLong(groupId)
                .array();
    }

    /**
     * Validates a request before it can be dispatched.
     *
     * @param bytes one complete request
     * @return decoded query and group identity
     * @throws ProtocolException for an unknown or malformed frame
     */
    public static Request readRequest(byte[] bytes) throws ProtocolException {
        if (bytes.length != REQUEST_SIZE) {
            throw new ProtocolException("Invalid task-group request length");
        }
        ByteBuffer frame = ByteBuffer.wrap(bytes);
        short id = readHeader(frame);
        for (Query query : Query.values()) {
            if (query.id == id) {
                return new Request(query, frame.getLong(), frame.getInt(), frame.getLong());
            }
        }
        throw new ProtocolException("Unknown task-group request " + id);
    }

    /**
     * Encodes a worker's response to a probe.
     *
     * @param active true if the group has an active context
     * @return one probe reply
     */
    public static byte[] executionReply(boolean active) {
        return frame(2, HEADER + 1).put((byte) (active ? 1 : 0)).array();
    }

    /**
     * Decodes a worker's probe reply.
     *
     * @param bytes one complete reply
     * @return true if the worker found an active context
     * @throws ProtocolException for a malformed or mismatched reply
     */
    public static boolean readExecutionReply(byte[] bytes) throws ProtocolException {
        ByteBuffer frame = ByteBuffer.wrap(bytes);
        if (readHeader(frame) != 2 || frame.remaining() != 1) {
            throw new ProtocolException("Invalid task-group execution reply");
        }
        byte value = frame.get();
        if (value != 0 && value != 1) {
            throw new ProtocolException("Invalid task-group execution flag");
        }
        return value != 0;
    }

    /**
     * Encodes a coordinator's address reply without performing DNS resolution.
     *
     * @param address assigned member, or null when there is no assignment
     * @return one address reply containing an unsigned host length, UTF-8 host and unsigned port
     * @throws ProtocolException if the address is empty, exceeds 1024 UTF-8 bytes or has port zero
     */
    public static byte[] addressReply(InetSocketAddress address) throws ProtocolException {
        if (address == null) {
            return frame(4, HEADER + 2).putShort((short) 0).array();
        }
        byte[] host = address.getHostString().getBytes(StandardCharsets.UTF_8);
        if (host.length == 0 || host.length > MAX_HOST || address.getPort() == 0) {
            throw new ProtocolException("Invalid task-group address");
        }
        return frame(4, HEADER + 4 + host.length)
                .putShort((short) host.length)
                .put(host)
                .putShort((short) address.getPort())
                .array();
    }

    /**
     * Decodes a coordinator's address reply. A zero host length denotes an unassigned group.
     *
     * @param bytes one complete reply
     * @return unresolved member address, or null when no member was assigned
     * @throws ProtocolException for a malformed or mismatched reply
     */
    public static InetSocketAddress readAddressReply(byte[] bytes) throws ProtocolException {
        ByteBuffer frame = ByteBuffer.wrap(bytes);
        if (readHeader(frame) != 4 || frame.remaining() < 2) {
            throw new ProtocolException("Invalid task-group address reply");
        }
        int length = Short.toUnsignedInt(frame.getShort());
        if (length == 0 && !frame.hasRemaining()) {
            return null;
        }
        if (length == 0 || length > MAX_HOST || frame.remaining() != length + 2) {
            throw new ProtocolException("Invalid task-group host length");
        }
        byte[] host = new byte[length];
        frame.get(host);
        int port = Short.toUnsignedInt(frame.getShort());
        if (port == 0) {
            throw new ProtocolException("Invalid task-group port");
        }
        try {
            String name =
                    StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(host)).toString();
            return InetSocketAddress.createUnresolved(name, port);
        } catch (CharacterCodingException e) {
            throw new ProtocolException("Invalid UTF-8 task-group host");
        }
    }

    private static ByteBuffer frame(int type, int size) {
        return ByteBuffer.allocate(size).putInt(MAGIC).putShort(VERSION).putShort((short) type);
    }

    private static short readHeader(ByteBuffer frame) throws ProtocolException {
        if (frame.remaining() < HEADER || frame.getInt() != MAGIC || frame.getShort() != VERSION) {
            throw new ProtocolException("Unsupported task-group frame");
        }
        return frame.getShort();
    }
}
