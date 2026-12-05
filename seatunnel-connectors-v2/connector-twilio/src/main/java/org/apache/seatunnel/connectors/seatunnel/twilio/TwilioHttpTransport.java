/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.twilio;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * One authenticated GET path over the JDK's blocking URLConnection: HTTP Basic with the account SID
 * and auth token, a per-request timeout and a bounded body. No redirects, cookies or retries here -
 * the reader owns the retry policy so that it stays interruptible and per window. The blocking
 * client is deliberate: long-lived engines (Zeta keeps one JVM for every job) must not be left
 * waiting for garbage collection on a hidden HTTP client selector thread after the reader closes,
 * so every request is sent inline on the calling thread and released before this method returns.
 */
class TwilioHttpTransport implements Closeable {
    /** Bound for a single response body, so a broken server cannot exhaust the heap. */
    static final int MAX_RESPONSE_BYTES = 33554432;

    private final String baseUrl;
    private final String authorization;
    private final int timeout;

    TwilioHttpTransport(TwilioConfig config) {
        this.baseUrl = config.getBaseUrl();
        this.authorization =
                "Basic "
                        + Base64.getEncoder()
                                .encodeToString(
                                        (config.getAccountSid() + ":" + config.getAuthToken())
                                                .getBytes(StandardCharsets.UTF_8));
        this.timeout = config.getTimeout();
    }

    /**
     * GETs {@code pathAndQuery} (relative, starting with '/' and already encoded) against the
     * configured origin. The reader owns the retry policy, so waits stay interruptible and per
     * window; the socket is released before this method returns, whatever the status.
     */
    Response get(String pathAndQuery) throws IOException, InterruptedException {
        URL url = URI.create(baseUrl + pathAndQuery).toURL();
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        try {
            connection.setConnectTimeout(timeout);
            connection.setReadTimeout(timeout);
            connection.setInstanceFollowRedirects(false);
            connection.setRequestMethod("GET");
            connection.setRequestProperty("Authorization", authorization);
            connection.setRequestProperty("Accept", "application/json");
            int status = connection.getResponseCode();
            try (InputStream body =
                    status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
                return Response.of(status, readAll(body), connection.getHeaderField("Retry-After"));
            }
        } finally {
            connection.disconnect();
        }
    }

    /** Reads an InputStream fully with an upper bound; a missing body reads as empty. */
    static byte[] readAll(InputStream input) throws IOException {
        if (input == null) {
            return new byte[0];
        }
        ByteArrayOutputStream output = new ByteArrayOutputStream(8192);
        byte[] buffer = new byte[8192];
        int count;
        while ((count = input.read(buffer)) != -1) {
            if (output.size() + count > MAX_RESPONSE_BYTES) {
                input.close();
                throw new IOException("Twilio response exceeded the maximum body size");
            }
            output.write(buffer, 0, count);
        }
        return output.toByteArray();
    }

    @Override
    public void close() {
        // Nothing persistent to release; kept for the try-with-resources shape used by the reader.
    }

    /** One list-page response: status, body bytes and the Retry-After header when present. */
    static final class Response {
        final int status;
        final byte[] body;
        final String retryAfter;

        Response(int status, String retryAfter) {
            this(status, new byte[0], retryAfter);
        }

        Response(int status, byte[] body, String retryAfter) {
            this.status = status;
            this.body = body;
            this.retryAfter = retryAfter;
        }

        static Response of(int status, byte[] body, String retryAfter) {
            return new Response(status, body, retryAfter);
        }
    }
}
