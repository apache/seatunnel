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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ProtocolException;
import java.nio.charset.StandardCharsets;

/**
 * Encoding of the version-one job-control messages, one complete frame per input or output stream.
 * Each frame starts with ASCII {@code ZETA}, an unsigned 16-bit version, an unsigned 16-bit message
 * type, and a positive 64-bit job ID. All integers use network byte order.
 *
 * <p>Readers validate the complete frame, including the end of the stream, before the server may
 * dispatch a command. V1 fixes existing message IDs and layouts. Incompatible changes require a new
 * protocol version; new message types need distinct request and response IDs. None of these methods
 * closes the caller's stream.
 */
public final class ZetaJobProtocol {

    /** HTTP Content-Type for a complete Zeta frame. */
    public static final String MEDIA_TYPE = "application/vnd.apache.seatunnel.zeta-rpc";
    /** Current wire version. */
    public static final int VERSION = 1;
    /** Maximum UTF-8 JSON submission size in bytes. */
    public static final int MAX_CONFIG_BYTES = 1 << 20;
    /** Maximum encoded frame size for all V1 requests. */
    public static final int MAX_REQUEST_SIZE = 16 + Integer.BYTES + MAX_CONFIG_BYTES;

    private static final int MAGIC = 0x5a455441; // ZETA
    private static final int MAX_STATUS_LENGTH = 64;

    private ZetaJobProtocol() {}

    /** Message numbers are wire constants. New commands append distinct request/response IDs. */
    public enum Command {
        /** Fetch a job status by ID. */
        GET_JOB_STATUS(1, 2),
        /** Submit a new JSON configuration using a specified job ID. */
        SUBMIT_JOB(3, 4),
        /** Request cancellation or force-stop of an existing job. */
        CANCEL_JOB(5, 6);

        private final int requestType;
        private final int responseType;

        Command(int requestType, int responseType) {
            this.requestType = requestType;
            this.responseType = responseType;
        }

        private static Command fromRequestType(int type) throws ProtocolException {
            for (Command command : values()) {
                if (command.requestType == type) {
                    return command;
                }
            }
            throw new ProtocolException("Unknown Zeta RPC request type " + type);
        }
    }

    /** Decoded command. The config is a UTF-8 JSON job document and exists only on submission. */
    public static final class Request {
        private final Command command;
        private final long jobId;
        private final byte[] config;
        private final boolean force;

        private Request(Command command, long jobId, byte[] config, boolean force) {
            this.command = command;
            this.jobId = jobId;
            this.config = config;
            this.force = force;
        }

        /** @return requested job operation */
        public Command getCommand() {
            return command;
        }

        /** @return positive engine job ID */
        public long getJobId() {
            return jobId;
        }

        /** @return submission bytes owned by this decoded request, or null for other commands */
        public byte[] getConfig() {
            return config;
        }

        /** @return true for a force-stop cancellation */
        public boolean isForce() {
            return force;
        }
    }

    /**
     * Writes a status request.
     *
     * @param out frame destination
     * @param jobId positive engine job ID
     * @throws IllegalArgumentException if the job ID is not positive
     * @throws IOException if the operation fails or the message violates the wire contract
     */
    public static void writeStatusRequest(OutputStream out, long jobId) throws IOException {
        writeHeader(new DataOutputStream(out), Command.GET_JOB_STATUS.requestType, jobId);
    }

    /**
     * Writes a submission with a caller-assigned ID for later reconciliation.
     *
     * @param output frame destination
     * @param jobId unused positive engine job ID
     * @param config UTF-8 JSON job document between 1 byte and 1 MiB
     * @throws IllegalArgumentException if the job ID is not positive
     * @throws IOException if the operation fails or the message violates the wire contract
     */
    public static void writeSubmitRequest(OutputStream output, long jobId, byte[] config)
            throws IOException {
        checkConfigLength(config.length);
        DataOutputStream out = new DataOutputStream(output);
        writeHeader(out, Command.SUBMIT_JOB.requestType, jobId);
        out.writeInt(config.length);
        out.write(config);
    }

    /**
     * Writes a cancellation request.
     *
     * @param output frame destination
     * @param jobId positive engine job ID
     * @param force select force-stop when true
     * @throws IllegalArgumentException if the job ID is not positive
     * @throws IOException if the operation fails or the message violates the wire contract
     */
    public static void writeCancelRequest(OutputStream output, long jobId, boolean force)
            throws IOException {
        DataOutputStream out = new DataOutputStream(output);
        writeHeader(out, Command.CANCEL_JOB.requestType, jobId);
        out.writeBoolean(force);
    }

    /**
     * Decodes and validates the wire framing before dispatch. Submission bytes are passed to the
     * job parser for UTF-8 and JSON interpretation.
     *
     * @param input stream containing exactly one frame
     * @return decoded operation, ID and command-specific arguments
     * @throws IOException if the operation fails or the message violates the wire contract
     */
    public static Request readRequest(InputStream input) throws IOException {
        DataInputStream in = new DataInputStream(input);
        Command command = Command.fromRequestType(readType(in));
        long jobId = readJobId(in);
        byte[] config = null;
        boolean force = false;
        if (command == Command.SUBMIT_JOB) {
            int length = in.readInt();
            checkConfigLength(length);
            // Stream the body through a bounded read; a claimed length alone allocates no large
            // buffer.
            config = in.readNBytes(length);
            if (config.length != length) {
                throw new EOFException("Truncated Zeta job configuration");
            }
        } else if (command == Command.CANCEL_JOB) {
            int option = in.readUnsignedByte();
            if (option > 1) {
                throw new ProtocolException("Invalid Zeta cancellation flag");
            }
            force = option == 1;
        }
        checkEnd(in);
        return new Request(command, jobId, config, force);
    }

    /**
     * Writes confirmation that the server accepted a submit or cancel request.
     *
     * @param output frame destination
     * @param command submit or cancel operation
     * @param jobId positive engine job ID
     * @throws IllegalArgumentException for a status command or a nonpositive job ID
     * @throws IOException if the operation fails or the message violates the wire contract
     */
    public static void writeAcknowledgment(OutputStream output, Command command, long jobId)
            throws IOException {
        if (command == Command.GET_JOB_STATUS) {
            throw new IllegalArgumentException("Job status response requires a status");
        }
        writeHeader(new DataOutputStream(output), command.responseType, jobId);
    }

    /**
     * Validates a submit or cancel acknowledgement against the original request.
     *
     * @param input received frame
     * @param command expected submit or cancel operation
     * @param expectedJobId expected engine job ID
     * @throws IllegalArgumentException for a status command, which requires a status response
     * @throws IOException if the operation fails or the message violates the wire contract
     */
    public static void readAcknowledgment(InputStream input, Command command, long expectedJobId)
            throws IOException {
        if (command == Command.GET_JOB_STATUS) {
            throw new IllegalArgumentException("Job status response requires a status");
        }
        DataInputStream in = new DataInputStream(input);
        readResponseHeader(in, command, expectedJobId);
        checkEnd(in);
    }

    /**
     * Writes the status name in one to 64 uppercase ASCII letters or underscores.
     *
     * @param output frame destination
     * @param jobId positive engine job ID
     * @param status public job status name
     * @throws IllegalArgumentException if the job ID is not positive
     * @throws IOException if the operation fails or the message violates the wire contract
     */
    public static void writeStatusResponse(OutputStream output, long jobId, String status)
            throws IOException {
        if (status.isEmpty() || status.length() > MAX_STATUS_LENGTH) {
            throw new ProtocolException("Invalid Zeta job status length");
        }
        for (int i = 0; i < status.length(); i++) {
            checkStatusCharacter(status.charAt(i));
        }
        DataOutputStream out = new DataOutputStream(output);
        writeHeader(out, Command.GET_JOB_STATUS.responseType, jobId);
        out.writeByte(status.length());
        out.write(status.getBytes(StandardCharsets.US_ASCII));
    }

    /**
     * Reads a status from the correlated response.
     *
     * @param input received frame
     * @param expectedJobId expected engine job ID
     * @return wire status name
     * @throws IOException if the operation fails or the message violates the wire contract
     */
    public static String readStatusResponse(InputStream input, long expectedJobId)
            throws IOException {
        DataInputStream in = new DataInputStream(input);
        readResponseHeader(in, Command.GET_JOB_STATUS, expectedJobId);
        int length = in.readUnsignedByte();
        if (length == 0 || length > MAX_STATUS_LENGTH) {
            throw new ProtocolException("Invalid Zeta job status length");
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        checkEnd(in);
        for (byte value : bytes) {
            checkStatusCharacter(value);
        }
        return new String(bytes, StandardCharsets.US_ASCII);
    }

    private static void writeHeader(DataOutputStream out, int type, long jobId) throws IOException {
        if (jobId <= 0) {
            throw new IllegalArgumentException("Job ID must be positive");
        }
        out.writeInt(MAGIC);
        out.writeShort(VERSION);
        out.writeShort(type);
        out.writeLong(jobId);
    }

    private static int readType(DataInputStream in) throws IOException {
        if (in.readInt() != MAGIC) {
            throw new ProtocolException("Invalid Zeta RPC magic");
        }
        int version = in.readUnsignedShort();
        if (version != VERSION) {
            throw new ProtocolException("Unsupported Zeta RPC version " + version);
        }
        return in.readUnsignedShort();
    }

    private static long readJobId(DataInputStream in) throws IOException {
        long jobId = in.readLong();
        if (jobId <= 0) {
            throw new ProtocolException("Job ID must be positive");
        }
        return jobId;
    }

    private static void readResponseHeader(DataInputStream in, Command command, long expectedJobId)
            throws IOException {
        if (readType(in) != command.responseType || readJobId(in) != expectedJobId) {
            throw new ProtocolException("Unexpected command or job ID in Zeta RPC response");
        }
    }

    private static void checkConfigLength(int length) throws ProtocolException {
        if (length <= 0 || length > MAX_CONFIG_BYTES) {
            throw new ProtocolException("Invalid Zeta job configuration length " + length);
        }
    }

    private static void checkEnd(DataInputStream in) throws IOException {
        if (in.read() != -1) {
            throw new ProtocolException("Trailing bytes in Zeta RPC message");
        }
    }

    private static void checkStatusCharacter(int value) throws ProtocolException {
        if ((value < 'A' || value > 'Z') && value != '_') {
            throw new ProtocolException("Invalid Zeta job status name");
        }
    }
}
