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
package org.apache.seatunnel.connectors.seatunnel.influxdbv2;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpException;
import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.config.MessageConstraints;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.impl.DefaultBHttpClientConnection;
import org.apache.http.message.BasicHttpEntityEnclosingRequest;
import org.apache.http.message.BasicHttpRequest;
import org.apache.http.protocol.HttpCoreContext;
import org.apache.http.protocol.HttpRequestExecutor;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Sends bounded native InfluxDB requests with connector-local trust and retry controls.
 *
 * <p>Only a confirmed refusal can replay a write body. Provider messages never enter diagnostics.
 */
final class InfluxV2Http implements AutoCloseable {
    private static final byte[] EMPTY = new byte[0];
    private static final int MANAGEMENT_BODY_BYTES = 65536;
    private static final long INTERRUPT_POLL_MS = 100;
    private static final Set<Integer> TRANSIENT_LOOKUP = Set.of(408, 429, 500, 502, 503, 504);
    private static final MessageConstraints HEADERS =
            MessageConstraints.custom().setMaxHeaderCount(64).setMaxLineLength(16384).build();

    private final InfluxV2Config config;
    private final SSLSocketFactory tls;
    // Bounds the whole HTTP exchange even when the socket keeps receiving small fragments.
    private final ScheduledThreadPoolExecutor watchdog;
    private volatile boolean closed;
    // Store the underlying socket before connecting so close can also interrupt setup and TLS.
    private Socket active;

    InfluxV2Http(InfluxV2Config config) {
        this.config = config;
        tls = config.secure ? config.socketFactory() : null;
        watchdog =
                new ScheduledThreadPoolExecutor(
                        1,
                        task -> {
                            Thread thread = new Thread(task, "influxdb-v2-http-deadline");
                            thread.setDaemon(true);
                            return thread;
                        });
        watchdog.setRemoveOnCancelPolicy(true);
    }

    long deadline() {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.operationTimeout);
    }

    /**
     * Performs a bounded retry of a read-only organization or bucket lookup.
     *
     * <p>The same resource query is reused for every attempt.
     */
    Reply get(String path, long deadline) throws IOException {
        for (int attempt = 0; ; ++attempt) {
            long wait = 0;
            try {
                Reply reply = exchange("GET", path, null, null, MANAGEMENT_BODY_BYTES, deadline);
                if (!TRANSIENT_LOOKUP.contains(reply.status) || attempt >= config.retries) {
                    return reply;
                }
                wait = reply.retryAfter;
            } catch (InfluxV2Exception ex) {
                throw ex;
            } catch (IOException ex) {
                remaining(deadline);
                if (attempt >= config.retries) {
                    throw new InfluxV2Exception("bucket or organization lookup transport failed");
                }
            }
            pause(wait, attempt, deadline);
        }
    }

    /**
     * Sends a bucket creation request once within the current flush deadline.
     *
     * <p>The caller reconciles any uncertain outcome using a read-only lookup.
     */
    Reply create(String path, byte[] json, long deadline) throws IOException {
        return exchange("POST", path, "application/json", json, MANAGEMENT_BODY_BYTES, deadline);
    }

    /**
     * Retries explicit throttling with the exact previously serialized line protocol.
     *
     * <p>A native HTTP 503 has to include a valid Retry-After instruction.
     */
    Reply write(String path, byte[] points, long deadline) throws IOException {
        for (int attempt = 0; ; ++attempt) {
            Reply reply = exchange("POST", path, "text/plain; charset=utf-8", points, 0, deadline);
            if (!(reply.status == 429 || reply.status == 503 && reply.retryAfter >= 0)
                    || attempt >= config.retries) {
                return reply;
            }
            pause(reply.retryAfter, attempt, deadline);
        }
    }

    private Reply exchange(
            String verb, String path, String type, byte[] payload, int readLimit, long deadline)
            throws IOException {
        long allotted =
                Math.min(remaining(deadline), TimeUnit.MILLISECONDS.toNanos(config.requestTimeout));
        long expires = System.nanoTime() + allotted;
        Socket raw = new Socket(Proxy.NO_PROXY);
        Thread owner = Thread.currentThread();
        ScheduledFuture<?> alarm = null;
        ScheduledFuture<?> interruptMonitor = null;
        boolean mayHaveSent = false;
        try {
            synchronized (this) {
                remaining(expires);
                active = raw;
                alarm = watchdog.schedule(() -> closeSocket(raw), allotted, TimeUnit.NANOSECONDS);
                // Task cancellation interrupts the owner, but a classic socket read ignores it.
                interruptMonitor =
                        watchdog.scheduleWithFixedDelay(
                                () -> {
                                    if (owner.isInterrupted()) {
                                        closeSocket(raw);
                                    }
                                },
                                INTERRUPT_POLL_MS,
                                INTERRUPT_POLL_MS,
                                TimeUnit.MILLISECONDS);
            }
            int timeout = (int) Math.max(1L, TimeUnit.NANOSECONDS.toMillis(allotted));
            raw.connect(
                    new InetSocketAddress(config.host, config.port),
                    Math.min(timeout, config.connectTimeout));
            raw.setSoTimeout(timeout);
            try (Socket socket = secureSocket(raw, expires);
                    DefaultBHttpClientConnection wire =
                            new DefaultBHttpClientConnection(8192, null, null, HEADERS)) {
                HttpRequest request;
                if (payload == null) {
                    request = new BasicHttpRequest(verb, path);
                } else {
                    BasicHttpEntityEnclosingRequest post =
                            new BasicHttpEntityEnclosingRequest(verb, path);
                    post.setEntity(new ByteArrayEntity(payload));
                    post.addHeader("Content-Length", Integer.toString(payload.length));
                    post.addHeader("Content-Type", type);
                    request = post;
                }
                request.addHeader("Authorization", "Token " + config.token);
                request.addHeader("Host", config.hostHeader);
                request.addHeader("Accept", "application/json");
                request.addHeader("Accept-Encoding", "identity");
                request.addHeader("Connection", "close");
                request.addHeader("User-Agent", "Apache-SeaTunnel-InfluxDBV2");

                remaining(expires);
                wire.bind(socket);
                // At this point a failed exchange can no longer prove that a POST was unsent.
                mayHaveSent = payload != null;
                HttpResponse response =
                        new HttpRequestExecutor().execute(request, wire, HttpCoreContext.create());
                int status = response.getStatusLine().getStatusCode();
                byte[] bytes =
                        readLimit > 0 && (status == 200 || status == 201)
                                ? readBody(response, readLimit, expires)
                                : EMPTY;
                remaining(expires);
                return new Reply(status, bytes, retryAfter(response));
            }
        } catch (InfluxV2Exception ex) {
            if (mayHaveSent) {
                throw new InfluxV2Exception(
                        "native POST outcome is unknown after HTTP exchange failure", true);
            }
            throw ex;
        } catch (HttpException ex) {
            throw new InfluxV2Exception(
                    mayHaveSent
                            ? "native POST outcome is unknown after a malformed HTTP response"
                            : "malformed native HTTP response",
                    mayHaveSent);
        } catch (IOException ex) {
            if (mayHaveSent) {
                throw new InfluxV2Exception(
                        "native POST outcome is unknown after HTTP transport failure", true);
            }
            throw new IOException("InfluxDBV2 HTTP transport failed");
        } finally {
            closeSocket(raw);
            if (alarm != null) {
                alarm.cancel(false);
            }
            if (interruptMonitor != null) {
                interruptMonitor.cancel(false);
            }
            synchronized (this) {
                active = null;
            }
        }
    }

    private Socket secureSocket(Socket raw, long deadline) throws IOException {
        if (tls == null) {
            return raw;
        }
        SSLSocket socket = (SSLSocket) tls.createSocket(raw, config.host, config.port, true);
        try {
            SSLParameters parameters = socket.getSSLParameters();
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            parameters.setProtocols(new String[] {"TLSv1.3", "TLSv1.2"});
            socket.setSSLParameters(parameters);
            socket.startHandshake();
            return socket;
        } catch (SSLException ex) {
            closeSocket(socket);
            remaining(deadline);
            throw new InfluxV2Exception("HTTPS certificate verification or negotiation failed");
        } catch (IOException | RuntimeException ex) {
            closeSocket(socket);
            throw ex;
        }
    }

    private byte[] readBody(HttpResponse response, int limit, long deadline) throws IOException {
        HttpEntity entity = response.getEntity();
        if (entity == null) {
            return EMPTY;
        }
        Header[] encodings = response.getHeaders("Content-Encoding");
        if (encodings.length > 1
                || encodings.length == 1
                        && !"identity".equalsIgnoreCase(encodings[0].getValue().trim())) {
            throw new InfluxV2Exception("unsupported management response encoding");
        }
        if (entity.getContentLength() > limit) {
            throw new InfluxV2Exception("management response exceeds its body limit");
        }
        InputStream stream = entity.getContent();
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        for (int count; (count = stream.read(buffer)) != -1; ) {
            remaining(deadline);
            if (count > limit - body.size()) {
                throw new InfluxV2Exception("management response exceeds its body limit");
            }
            body.write(buffer, 0, count);
        }
        return body.toByteArray();
    }

    private static long retryAfter(HttpResponse response) {
        long delay = -1;
        for (Header header : response.getHeaders("Retry-After")) {
            String text = header.getValue().trim();
            try {
                long wait =
                        text.matches("[0-9]+")
                                ? Math.multiplyExact(Long.parseLong(text), 1000)
                                : Duration.between(
                                                Instant.now(),
                                                ZonedDateTime.parse(
                                                                text,
                                                                DateTimeFormatter
                                                                        .RFC_1123_DATE_TIME)
                                                        .toInstant())
                                        .toMillis();
                delay = Math.max(delay, Math.max(0, wait));
            } catch (ArithmeticException | NumberFormatException ex) {
                return Long.MAX_VALUE;
            } catch (DateTimeException ex) {
                // Invalid server delay is ineligible for the write-specific HTTP 503 retry.
            }
        }
        return delay;
    }

    private void pause(long retryAfter, int attempt, long deadline) throws InfluxV2Exception {
        long delay = Math.max(retryAfter, Math.min(5000L, 250L << attempt));
        if (delay > config.retryDelay) {
            throw new InfluxV2Exception("server retry delay exceeds max_retry_delay_ms");
        }
        long nanos = TimeUnit.MILLISECONDS.toNanos(delay);
        if (nanos >= remaining(deadline)) {
            throw new InfluxV2Exception("retry delay exceeds the operation deadline");
        }
        long until = System.nanoTime() + nanos;
        while (nanos > 0) {
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(nanos, TimeUnit.MILLISECONDS.toNanos(100L)));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new InfluxV2Exception("HTTP operation interrupted");
            }
            remaining(deadline);
            nanos = until - System.nanoTime();
        }
    }

    private long remaining(long deadline) throws InfluxV2Exception {
        if (closed || Thread.currentThread().isInterrupted()) {
            throw new InfluxV2Exception("HTTP operation interrupted");
        }
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            throw new InfluxV2Exception("HTTP operation deadline exceeded");
        }
        return left;
    }

    /**
     * Ends the active exchange and releases the per-writer deadline thread.
     *
     * <p>No new exchange can register a socket once the writer is closed.
     */
    @Override
    public synchronized void close() {
        closed = true;
        closeSocket(active);
        watchdog.shutdownNow();
    }

    private static void closeSocket(Socket socket) {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // The closed connection is never reused.
            }
        }
    }

    /**
     * Holds an HTTP status and only the allowed bounded management body.
     *
     * <p>Write replies carry no provider diagnostic text or point data.
     */
    static final class Reply {
        final int status;
        final byte[] bytes;
        final long retryAfter;

        Reply(int status, byte[] bytes, long retryAfter) {
            this.status = status;
            this.bytes = bytes;
            this.retryAfter = retryAfter;
        }
    }
}
