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

package org.apache.seatunnel.connectors.seatunnel.google.drive;

import org.apache.http.HttpEntity;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.connectors.seatunnel.google.drive.GoogleDriveErrors.failure;

/**
 * One bounded HTTP GET path for Drive API calls. Redirects, cookies, compression and implicit
 * client retries are disabled; the reader owns retry decisions and deadline-aware waiting.
 */
class GoogleDriveHttpTransport implements Closeable {
    private static final int BUFFER_SIZE = 8192;
    private static final int IN_MEMORY_PREFIX_BYTES = 64 * 1024;
    static final int MAX_ERROR_BODY_BYTES = 64 * 1024;

    private final CloseableHttpClient client;
    private final ScheduledThreadPoolExecutor deadlines;
    private final int timeoutMillis;
    private volatile boolean closed;
    private volatile HttpGet active;

    GoogleDriveHttpTransport() {
        this(GoogleDriveConfig.REQUEST_TIMEOUT_MILLIS);
    }

    GoogleDriveHttpTransport(int timeoutMillis) {
        this.timeoutMillis = timeoutMillis;
        this.client =
                HttpClients.custom()
                        .disableAutomaticRetries()
                        .disableRedirectHandling()
                        .disableCookieManagement()
                        .disableContentCompression()
                        .build();
        this.deadlines =
                new ScheduledThreadPoolExecutor(
                        1,
                        task -> {
                            Thread thread = new Thread(task, "google-drive-request-deadline");
                            thread.setDaemon(true);
                            return thread;
                        });
        this.deadlines.setRemoveOnCancelPolicy(true);
    }

    void checkActive() throws IOException {
        if (closed || Thread.currentThread().isInterrupted()) {
            throw failure("request cancelled");
        }
    }

    /**
     * Executes a single GET and buffers at most {@code maxBytes} of a successful (HTTP 200)
     * response body. Known Content-Length above the limit fails before reading; streamed bytes are
     * counted on every read. Non-200 error bodies are bounded separately by {@link
     * #MAX_ERROR_BODY_BYTES} so an error status and its Retry-After hint still reach the reader
     * even when the configured file size limit is smaller than the error payload. A successful body
     * shorter than its declared Content-Length is reported as a transport failure so the caller can
     * retry the same request from scratch.
     */
    Response get(String url, String token, long maxBytes) throws IOException {
        checkActive();
        HttpGet request = new HttpGet(url);
        active = request;
        ScheduledFuture<?> abort = null;
        try {
            checkActive();
            request.setConfig(
                    RequestConfig.custom()
                            .setConnectTimeout(timeoutMillis)
                            .setConnectionRequestTimeout(timeoutMillis)
                            .setSocketTimeout(timeoutMillis)
                            .setRedirectsEnabled(false)
                            .build());
            request.setHeader("Accept-Encoding", "identity");
            if (token != null) {
                request.setHeader("Authorization", "Bearer " + token);
            }
            abort = deadlines.schedule(request::abort, timeoutMillis, TimeUnit.MILLISECONDS);
            try (CloseableHttpResponse response = client.execute(request)) {
                int status = response.getStatusLine().getStatusCode();
                // Capture the status and retry hint before touching the body. A broken or
                // truncated error body must not discard a 429 or its Retry-After header.
                String retryAfter =
                        response.getFirstHeader("Retry-After") == null
                                ? null
                                : response.getFirstHeader("Retry-After").getValue();
                HttpEntity entity = response.getEntity();
                long contentLength = entity == null ? 0 : entity.getContentLength();
                byte[] body;
                if (entity == null) {
                    body = new byte[0];
                } else if (status == 200) {
                    if (contentLength > maxBytes) {
                        request.abort();
                        throw new SizeLimitException();
                    }
                    // Only close the stream after a complete read to reuse the connection.
                    // On overflow, closing the response directly avoids draining a large body.
                    InputStream input = entity.getContent();
                    if (contentLength >= 0) {
                        body = new byte[Math.toIntExact(contentLength)];
                        new DataInputStream(input).readFully(body);
                    } else {
                        body = readBounded(input, Math.toIntExact(maxBytes));
                    }
                    input.close();
                } else {
                    try {
                        body = entity.getContent().readNBytes(MAX_ERROR_BODY_BYTES);
                    } catch (IOException e) {
                        checkActive();
                        body = new byte[0];
                    }
                }
                checkActive();
                if (status == 200 && request.isAborted()) {
                    throw failure("HTTP request timed out");
                }
                return new Response(status, body, retryAfter);
            }
        } catch (SizeLimitException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            checkActive();
            throw failure(
                    request.isAborted()
                            ? "HTTP request timed out"
                            : "HTTP transport request failed");
        } finally {
            if (abort != null) {
                abort.cancel(false);
            }
            request.abort();
            active = null;
        }
    }

    /**
     * Unknown lengths cannot be allocated exactly in advance. Keep a small prefix in memory and
     * spool only the remainder to a delete-on-close file. This avoids growing and then duplicating
     * a full response in the heap when constructing the row's byte array.
     */
    static byte[] readBounded(InputStream input, int limit) throws IOException {
        byte[] prefix = new byte[Math.min(limit, IN_MEMORY_PREFIX_BYTES)];
        int size = input.readNBytes(prefix, 0, prefix.length);
        if (size < prefix.length) {
            return Arrays.copyOf(prefix, size);
        }
        int next = input.read();
        if (next == -1) {
            return prefix;
        }
        if (size == limit) {
            throw new SizeLimitException();
        }
        Path path = Files.createTempFile("seatunnel-google-drive-", ".tmp");
        try (FileChannel file =
                FileChannel.open(
                        path,
                        StandardOpenOption.READ,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.DELETE_ON_CLOSE)) {
            OutputStream output = Channels.newOutputStream(file);
            output.write(next);
            size++;
            byte[] buffer = new byte[BUFFER_SIZE];
            int count;
            while ((count = input.read(buffer, 0, Math.min(buffer.length, limit - size + 1)))
                    != -1) {
                if (count > limit - size) {
                    throw new SizeLimitException();
                }
                output.write(buffer, 0, count);
                size += count;
            }
            byte[] body = Arrays.copyOf(prefix, size);
            file.position(0);
            // FileChannel can allocate a direct staging buffer as large as each heap read.
            DataInputStream tail = new DataInputStream(Channels.newInputStream(file));
            for (int offset = prefix.length; offset < size; offset += BUFFER_SIZE) {
                tail.readFully(body, offset, Math.min(BUFFER_SIZE, size - offset));
            }
            return body;
        } finally {
            Files.deleteIfExists(path);
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        HttpGet request = active;
        if (request != null) {
            request.abort();
        }
        deadlines.shutdownNow();
        client.close();
    }

    static final class Response {
        final int status;
        final byte[] body;
        final String retryAfter;

        Response(int status, byte[] body, String retryAfter) {
            this.status = status;
            this.body = body;
            this.retryAfter = retryAfter;
        }
    }

    static final class SizeLimitException extends IOException {
        SizeLimitException() {
            super("GoogleDrive: response size limit exceeded");
        }
    }
}
