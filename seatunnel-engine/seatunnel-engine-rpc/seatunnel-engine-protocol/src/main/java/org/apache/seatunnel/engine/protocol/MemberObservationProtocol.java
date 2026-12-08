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

import java.io.IOException;
import java.net.ProtocolException;
import java.nio.charset.StandardCharsets;

/**
 * Member job-control, event and observation messages. The versioned ZOBS envelope contains one
 * length-prefixed UTF-8 JSON value. Each operation defines its request and response schema and uses
 * the same identifier in both directions. No Java class names are transmitted.
 */
public final class MemberObservationProtocol {
    private static final int MAGIC = 0x5a4f4253; // ZOBS

    private MemberObservationProtocol() {}

    /** Stable operation identifiers shared by all member transports. */
    public enum Operation {
        STATUS(1),
        CANCEL(2),
        SAVEPOINT(3),
        SUBMIT(4),
        DAG(5),
        METRICS(6),
        DIAGNOSTICS(7),
        CHECKPOINTS(8),
        EVENTS(9),
        WORKER_JOBS(10),
        WORKER_GROUPS(11),
        HTTP_PORT(12),
        HEALTH(13),
        CLEAN_LOG(14),
        PENDING(15),
        OVERVIEW(16),
        WORKERS(17),
        CHECKPOINT_OVERVIEW(18),
        CHECKPOINT_HISTORY(19),
        TASK_MAPPING(20),
        /** Job ID to the job detail document, including the unknown-job response. */
        JOB_DETAIL(21),
        /** A summary flag selects the full or abbreviated running-job array. */
        RUNNING_JOBS(22),
        /** A state name, or an empty string for every state, selects the retained-job array. */
        FINISHED_JOBS(23),
        /** State, zero-based start and row count to a document containing data and total. */
        FINISHED_JOB_PAGE(24);
        private final int id;

        Operation(int id) {
            this.id = id;
        }

        private static Operation fromId(int id) throws IOException {
            for (Operation op : values()) {
                if (op.id == id) {
                    return op;
                }
            }
            throw new IOException("Unknown member observation command " + id);
        }
    }

    /** Returns whether the frame belongs to this service, including unknown versions. */
    public static boolean matches(byte[] frame) {
        return MemberRpcFrame.matches(frame, MAGIC);
    }

    /** Encodes the JSON body of a request or response for the given operation. */
    public static byte[] encode(Operation operation, String json) throws IOException {
        return MemberRpcFrame.encode(
                MAGIC,
                operation.id,
                out -> MemberRpcFrame.writeBytes(out, json.getBytes(StandardCharsets.UTF_8)));
    }

    /** Reads the entire message and rejects invalid identifiers, lengths and trailing bytes. */
    public static Message decode(byte[] frame) throws IOException {
        MemberRpcFrame.Reader reader = MemberRpcFrame.open(frame, MAGIC);
        Operation operation = Operation.fromId(reader.command());
        byte[] json = MemberRpcFrame.readBytes(reader.input());
        reader.end();
        return new Message(operation, new String(json, StandardCharsets.UTF_8));
    }

    /** A validated frame whose operation determines the JSON body schema. */
    public static final class Message {
        public final Operation operation;
        public final String json;

        private Message(Operation operation, String json) {
            this.operation = operation;
            this.json = json;
        }

        /** Returns the response body after matching its operation to the outstanding call. */
        public String responseTo(Operation request) throws IOException {
            if (operation != request) {
                throw new ProtocolException(
                        "Unexpected member observation response " + operation + " to " + request);
            }
            return json;
        }
    }
}
