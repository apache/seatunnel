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

import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.common.exception.JobExecutionException;
import org.apache.seatunnel.engine.common.exception.MissingJobException;
import org.apache.seatunnel.engine.common.exception.RestoringJobException;
import org.apache.seatunnel.engine.common.exception.SavepointException;

import java.io.IOException;
import java.net.ProtocolException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * Version-one response to a member operation. An eight-byte big-endian header contains the ASCII
 * magic ZRPL, the unsigned 16-bit version and the unsigned 16-bit outcome. The remaining bytes
 * contain the service's binary response on success or a UTF-8 diagnostic on failure. Stable outcome
 * IDs let a worker distinguish a missing job from a coordinator restoring that job.
 */
public final class MemberReplyProtocol {
    private static final int MAGIC = 0x5a52504c;
    private static final short VERSION = 1;
    private static final int HEADER_SIZE = 8;
    private static final int MAX_DIAGNOSTIC_CHARS = 2048;

    private MemberReplyProtocol() {}

    private enum Outcome {
        SUCCESS(0),
        FAILED(1),
        INVALID_REQUEST(2),
        MISSING_JOB(3),
        RESTORING_JOB(4),
        CANCELLED(5),
        UNAUTHORIZED(6),
        INVALID_ARGUMENT(7),
        JOB_EXECUTION(8),
        SAVEPOINT(9);

        private final short id;

        Outcome(int id) {
            this.id = (short) id;
        }

        static Outcome decode(short id) throws ProtocolException {
            for (Outcome outcome : values()) {
                if (outcome.id == id) {
                    return outcome;
                }
            }
            throw new ProtocolException("Unknown member RPC outcome " + Short.toUnsignedInt(id));
        }
    }

    /**
     * Encodes the result already produced by the service. Oversized results become explicit
     * application failures so both transports return the same outcome.
     *
     * @param payload complete service response including any operation-specific fields
     * @return engine response frame
     */
    public static byte[] success(byte[] payload) {
        if (payload == null || payload.length > MemberRpcFrame.MAX_FRAME_BYTES - HEADER_SIZE) {
            return failure(new EngineOperationException("Invalid member RPC response size"));
        }
        return encode(Outcome.SUCCESS, payload);
    }

    /**
     * Maps execution exceptions to stable wire outcomes. The peer receives a bounded diagnostic
     * message and can apply its own retry policy. Java exception classes and stack traces are
     * local.
     *
     * @param failure the synchronous or asynchronous failure observed by the dispatcher
     * @return engine response frame
     */
    public static byte[] failure(Throwable failure) {
        while ((failure instanceof CompletionException || failure instanceof ExecutionException)
                && failure.getCause() != null) {
            failure = failure.getCause();
        }
        Outcome outcome;
        if (failure instanceof MissingJobException) {
            outcome = Outcome.MISSING_JOB;
        } else if (failure instanceof RestoringJobException) {
            outcome = Outcome.RESTORING_JOB;
        } else if (failure instanceof JobExecutionException) {
            outcome = Outcome.JOB_EXECUTION;
        } else if (failure instanceof SavepointException) {
            outcome = Outcome.SAVEPOINT;
        } else if (failure instanceof ProtocolException) {
            outcome = Outcome.INVALID_REQUEST;
        } else if (failure instanceof IllegalArgumentException) {
            outcome = Outcome.INVALID_ARGUMENT;
        } else if (failure instanceof SecurityException) {
            outcome = Outcome.UNAUTHORIZED;
        } else if (failure instanceof CancellationException) {
            outcome = Outcome.CANCELLED;
        } else {
            outcome = Outcome.FAILED;
        }
        String message = failure.getMessage();
        if (message == null) {
            message = outcome.name();
        }
        String diagnostic = message.substring(0, Math.min(message.length(), MAX_DIAGNOSTIC_CHARS));
        return encode(outcome, diagnostic.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] encode(Outcome outcome, byte[] payload) {
        return ByteBuffer.allocate(HEADER_SIZE + payload.length)
                .putInt(MAGIC)
                .putShort(VERSION)
                .putShort(outcome.id)
                .put(payload)
                .array();
    }

    /**
     * Validates the complete response, returns successful service bytes or raises the corresponding
     * local exception. An unknown outcome or version cannot be interpreted as success.
     *
     * @param frame engine response received from the peer
     * @return decoded service response on success
     * @throws IOException if framing, diagnostic encoding or request arguments are invalid
     */
    public static byte[] decode(byte[] frame) throws IOException {
        if (frame == null
                || frame.length < HEADER_SIZE
                || frame.length > MemberRpcFrame.MAX_FRAME_BYTES) {
            throw new ProtocolException("Invalid member RPC response length");
        }
        ByteBuffer in = ByteBuffer.wrap(frame);
        if (in.getInt() != MAGIC || in.getShort() != VERSION) {
            throw new ProtocolException("Invalid member RPC response header");
        }
        Outcome outcome = Outcome.decode(in.getShort());
        if (outcome == Outcome.SUCCESS) {
            return Arrays.copyOfRange(frame, HEADER_SIZE, frame.length);
        }
        if (in.remaining() > MAX_DIAGNOSTIC_CHARS * 4) {
            throw new ProtocolException("Oversized member RPC diagnostic");
        }
        String message = StandardCharsets.UTF_8.newDecoder().decode(in).toString();
        switch (outcome) {
            case INVALID_REQUEST:
                throw new ProtocolException(message);
            case INVALID_ARGUMENT:
                throw new IllegalArgumentException(message);
            case MISSING_JOB:
                throw new MissingJobException(message);
            case RESTORING_JOB:
                throw new RestoringJobException(message);
            case JOB_EXECUTION:
                throw new JobExecutionException(message);
            case SAVEPOINT:
                throw new SavepointException(message);
            case UNAUTHORIZED:
                throw new SecurityException(message);
            case CANCELLED:
                throw new CancellationException(message);
            default:
                throw new EngineOperationException(message);
        }
    }
}
