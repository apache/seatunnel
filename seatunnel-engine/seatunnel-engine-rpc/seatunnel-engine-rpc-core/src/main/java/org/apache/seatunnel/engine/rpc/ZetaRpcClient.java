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

package org.apache.seatunnel.engine.rpc;

import org.apache.seatunnel.engine.protocol.ZetaJobProtocol;
import org.apache.seatunnel.engine.protocol.ZetaJobProtocol.Command;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Authenticator;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.time.Duration;
import java.util.Objects;

/**
 * Client for version 1 of the Zeta job-control protocol carried over an engine HTTP or HTTPS
 * endpoint. Instances can be reused across calls. Authentication and TLS use the JDK HTTP stack.
 *
 * <p>Use {@link #supportsProtocol()} to discover support before choosing between this client and a
 * 3.1.0 client. A mutating call checks support before sending its body. If the connection fails
 * after the request was sent, reconcile the job by ID before deciding whether to issue a new
 * command: the server may already have accepted the original one.
 */
public final class ZetaRpcClient {

    /** Path relative to the configured HTTP context. */
    public static final String PATH = "/zeta/rpc";
    /** Header in the response to HTTP OPTIONS declaring the supported protocol version. */
    public static final String VERSION_HEADER = "Zeta-Rpc-Version";

    private final URL endpoint;
    private final int timeoutMillis;
    private final Authenticator authenticator;

    /**
     * Uses the JDK's default authentication settings.
     *
     * @param endpoint HTTP(S) URI including the configured Jetty context path followed by {@link
     *     #PATH}
     * @param timeout positive connect and read timeout of at most {@link Integer#MAX_VALUE}
     *     milliseconds
     * @throws IllegalArgumentException if the URI is not HTTP(S) or the timeout is outside the
     *     supported millisecond range
     * @throws ArithmeticException if the duration overflows when converted to milliseconds
     * @throws IOException if the endpoint cannot be converted to an HTTP URL
     */
    public ZetaRpcClient(URI endpoint, Duration timeout) throws IOException {
        this(endpoint, timeout, null);
    }

    /**
     * Creates a client using a per-client authenticator for HTTP authentication challenges.
     *
     * @param endpoint HTTP(S) URI including the configured Jetty context path followed by {@link
     *     #PATH}
     * @param timeout positive connect and read timeout of at most {@link Integer#MAX_VALUE}
     *     milliseconds
     * @param authenticator credentials provider; null uses the default JDK authentication settings
     * @throws IllegalArgumentException if the URI is not HTTP(S) or the timeout is outside the
     *     supported millisecond range
     * @throws ArithmeticException if the duration overflows when converted to milliseconds
     * @throws IOException if the endpoint cannot be converted to an HTTP URL
     */
    public ZetaRpcClient(URI endpoint, Duration timeout, Authenticator authenticator)
            throws IOException {
        Objects.requireNonNull(endpoint, "endpoint");
        this.authenticator = authenticator;
        if (!"http".equalsIgnoreCase(endpoint.getScheme())
                && !"https".equalsIgnoreCase(endpoint.getScheme())) {
            throw new IllegalArgumentException("Zeta RPC requires an HTTP or HTTPS endpoint");
        }
        this.endpoint = endpoint.toURL();
        long millis = timeout.toMillis();
        if (millis <= 0 || millis > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("RPC timeout must fit a positive millisecond value");
        }
        this.timeoutMillis = (int) millis;
    }

    /**
     * Queries a job by its existing positive ID.
     *
     * @param jobId engine job ID
     * @return the status name, including {@code UNKNOWABLE} for an absent job
     * @throws IllegalArgumentException if the job ID is not positive
     * @throws IOException on a transport error, server rejection, or incompatible response
     */
    public String getJobStatus(long jobId) throws IOException {
        ByteArrayOutputStream request = new ByteArrayOutputStream();
        ZetaJobProtocol.writeStatusRequest(request, jobId);
        return call(Command.GET_JOB_STATUS, jobId, request.toByteArray());
    }

    /**
     * Submits a UTF-8 JSON job configuration with a caller-assigned ID. A caller may use the ID to
     * query the outcome after an interrupted exchange. An acknowledgement means submission returned
     * successfully. The job may still be queued.
     *
     * @param jobId unused positive engine job ID
     * @param config UTF-8 JSON job document of 1 to {@link ZetaJobProtocol#MAX_CONFIG_BYTES} bytes
     * @throws IllegalArgumentException if the job ID is not positive
     * @throws IOException on a transport error, server rejection, or incompatible response
     */
    public void submitJob(long jobId, byte[] config) throws IOException {
        ByteArrayOutputStream request = new ByteArrayOutputStream();
        ZetaJobProtocol.writeSubmitRequest(request, jobId, config);
        call(Command.SUBMIT_JOB, jobId, request.toByteArray());
    }

    /**
     * Requests cancellation. Query status to observe when the job reaches a terminal state.
     *
     * @param jobId existing positive engine job ID
     * @param force use the engine's force-stop path when true
     * @throws IllegalArgumentException if the job ID is not positive
     * @throws IOException on a transport error, server rejection, or incompatible response
     */
    public void cancelJob(long jobId, boolean force) throws IOException {
        ByteArrayOutputStream request = new ByteArrayOutputStream();
        ZetaJobProtocol.writeCancelRequest(request, jobId, force);
        call(Command.CANCEL_JOB, jobId, request.toByteArray());
    }

    /**
     * Returns false for an older server without the Zeta protocol. Authentication failures and
     * transport errors are surfaced so callers cannot mistake them for a legacy peer.
     *
     * @return true if the endpoint advertises the client's protocol version
     * @throws IOException on a transport error or failed HTTP negotiation
     */
    public boolean supportsProtocol() throws IOException {
        HttpURLConnection connection = openConnection();
        try {
            connection.setRequestMethod("OPTIONS");
            int code = connection.getResponseCode();
            if (code == HttpURLConnection.HTTP_NOT_FOUND
                    || code == HttpURLConnection.HTTP_BAD_METHOD) {
                return false;
            }
            checkSuccess(code);
            return Integer.toString(ZetaJobProtocol.VERSION)
                    .equals(connection.getHeaderField(VERSION_HEADER));
        } finally {
            connection.disconnect();
        }
    }

    private String call(Command command, long jobId, byte[] request) throws IOException {
        boolean mutating = command != Command.GET_JOB_STATUS;
        if (mutating && !supportsProtocol()) {
            throw new IOException("Peer does not support Zeta RPC v1; command was not sent");
        }

        HttpURLConnection connection = openConnection();
        try {
            connection.setRequestMethod("POST");
            connection.setDoOutput(true);
            if (mutating) {
                // Streaming mode disables automatic POST replay on a broken connection. The
                // capability request already had an opportunity to complete HTTP authentication.
                connection.setFixedLengthStreamingMode(request.length);
            }
            connection.setRequestProperty("Content-Type", ZetaJobProtocol.MEDIA_TYPE);
            connection.setRequestProperty("Accept", ZetaJobProtocol.MEDIA_TYPE);
            try (OutputStream output = connection.getOutputStream()) {
                output.write(request);
            }
            int code = connection.getResponseCode();
            if (code != HttpURLConnection.HTTP_OK) {
                throw new IOException("Zeta " + command + " returned HTTP " + code);
            }
            if (!ZetaJobProtocol.MEDIA_TYPE.equalsIgnoreCase(connection.getContentType())) {
                throw new IOException("Unexpected media type in Zeta " + command + " response");
            }
            try (InputStream input = connection.getInputStream()) {
                if (command == Command.GET_JOB_STATUS) {
                    return ZetaJobProtocol.readStatusResponse(input, jobId);
                }
                ZetaJobProtocol.readAcknowledgment(input, command, jobId);
                return null;
            }
        } finally {
            connection.disconnect();
        }
    }

    private HttpURLConnection openConnection() throws IOException {
        HttpURLConnection connection = (HttpURLConnection) endpoint.openConnection();
        if (authenticator != null) {
            connection.setAuthenticator(authenticator);
        }
        connection.setInstanceFollowRedirects(false);
        connection.setConnectTimeout(timeoutMillis);
        connection.setReadTimeout(timeoutMillis);
        return connection;
    }

    private static void checkSuccess(int code) throws IOException {
        if (code < 200 || code >= 300) {
            throw new IOException("Zeta protocol negotiation returned HTTP " + code);
        }
    }
}
