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
package org.apache.seatunnel.connectors.seatunnel.databrickslakehouse;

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
 * Sends bounded workspace HTTPS calls without logging request contents or following redirects.
 *
 * <p>Retries require the caller to identify a replayable operation.
 */
final class LakehouseHttp implements AutoCloseable {
    private static final byte[] EMPTY = new byte[0];
    private static final Set<Integer> TRANSIENT = Set.of(408, 429, 500, 502, 503, 504);
    private static final MessageConstraints HEADERS =
            MessageConstraints.custom().setMaxHeaderCount(64).setMaxLineLength(16384).build();

    private final LakehouseConfig config;
    private final SSLSocketFactory tls;
    private final ScheduledThreadPoolExecutor timers;
    private volatile boolean closed;
    private Socket active;

    LakehouseHttp(LakehouseConfig config) {
        this.config = config;
        tls = config.socketFactory();
        timers =
                new ScheduledThreadPoolExecutor(
                        1,
                        task -> {
                            Thread thread = new Thread(task, "databricks-lakehouse-https");
                            thread.setDaemon(true);
                            return thread;
                        });
        timers.setRemoveOnCancelPolicy(true);
    }

    long deadline(int milliseconds) {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(milliseconds);
    }

    /**
     * Performs one request and retries only operations explicitly declared replayable.
     *
     * <p>HTTP status and I/O failures remain separate from safely diagnosed TLS and body errors.
     */
    Reply request(
            String verb,
            String path,
            String type,
            byte[] data,
            boolean replayable,
            int readLimit,
            long deadline)
            throws IOException {
        for (int attempt = 0; ; ++attempt) {
            long retry = 0;
            try {
                Reply reply = exchange(verb, path, type, data, readLimit, deadline);
                if (!replayable || !TRANSIENT.contains(reply.status) || attempt >= config.retries) {
                    return reply;
                }
                retry = reply.retryDelay;
            } catch (LakehouseException ex) {
                throw ex;
            } catch (IOException ex) {
                remaining(deadline);
                if (!replayable || attempt >= config.retries) {
                    throw new LakehouseException("workspace HTTPS transport failed");
                }
            }
            long delay = Math.max(retry, Math.min(5000, 250L << attempt));
            if (delay > config.maxRetryDelay) {
                throw new LakehouseException("workspace retry delay exceeds max_retry_delay_ms");
            }
            pause(delay, deadline);
        }
    }

    private Reply exchange(
            String verb, String path, String type, byte[] data, int readLimit, long deadline)
            throws IOException {
        long limit =
                Math.min(remaining(deadline), TimeUnit.MILLISECONDS.toNanos(config.requestTimeout));
        long expires = System.nanoTime() + limit;
        Socket raw = new Socket(Proxy.NO_PROXY);
        ScheduledFuture<?> alarm = null;
        try {
            synchronized (this) {
                remaining(expires);
                active = raw;
                alarm = timers.schedule(() -> closeSocket(raw), limit, TimeUnit.NANOSECONDS);
            }
            int timeout = (int) Math.max(1L, TimeUnit.NANOSECONDS.toMillis(limit));
            raw.connect(
                    new InetSocketAddress(config.host, 443),
                    Math.min(timeout, config.connectTimeout));
            raw.setSoTimeout(timeout);
            try (SSLSocket socket = (SSLSocket) tls.createSocket(raw, config.host, 443, true);
                    DefaultBHttpClientConnection wire =
                            new DefaultBHttpClientConnection(8192, null, null, HEADERS)) {
                SSLParameters parameters = socket.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                parameters.setProtocols(new String[] {"TLSv1.3", "TLSv1.2"});
                socket.setSSLParameters(parameters);
                try {
                    socket.startHandshake();
                } catch (SSLException ex) {
                    remaining(expires);
                    throw new LakehouseException(
                            "workspace HTTPS certificate verification or negotiation failed");
                }
                HttpRequest request;
                if (data == null) {
                    request = new BasicHttpRequest(verb, path);
                } else {
                    BasicHttpEntityEnclosingRequest upload =
                            new BasicHttpEntityEnclosingRequest(verb, path);
                    upload.setEntity(new ByteArrayEntity(data));
                    upload.addHeader("Content-Length", Integer.toString(data.length));
                    upload.addHeader("Content-Type", type);
                    request = upload;
                }
                request.addHeader("Authorization", "Bearer " + config.token);
                request.addHeader("Host", config.host);
                request.addHeader("Accept", "application/json, application/octet-stream");
                request.addHeader("Accept-Encoding", "identity");
                request.addHeader("User-Agent", "Apache-SeaTunnel-DatabricksLakehouse");
                request.addHeader("Connection", "close");
                remaining(expires);
                wire.bind(socket);
                HttpResponse response =
                        new HttpRequestExecutor().execute(request, wire, HttpCoreContext.create());
                int status = response.getStatusLine().getStatusCode();
                byte[] bytes =
                        status == 200 && readLimit > 0 ? body(response, readLimit, expires) : EMPTY;
                return new Reply(
                        status, bytes, TRANSIENT.contains(status) ? retryAfter(response) : 0);
            } catch (HttpException ex) {
                throw new LakehouseException("malformed workspace HTTP response");
            }
        } finally {
            closeSocket(raw);
            if (alarm != null) {
                alarm.cancel(false);
            }
            synchronized (this) {
                active = null;
            }
        }
    }

    private byte[] body(HttpResponse response, int maximum, long deadline) throws IOException {
        HttpEntity entity = response.getEntity();
        if (entity == null) {
            return EMPTY;
        }
        Header[] encodings = response.getHeaders("Content-Encoding");
        if (encodings.length > 1
                || encodings.length == 1
                        && !"identity".equalsIgnoreCase(encodings[0].getValue().trim())) {
            throw new LakehouseException("unexpected workspace response content encoding");
        }
        if (entity.getContentLength() > maximum) {
            throw new LakehouseException("workspace response exceeds the body limit");
        }
        // The socket owns the entity. Do not drain unread response bytes after rejecting a body.
        InputStream input = entity.getContent();
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        byte[] block = new byte[8192];
        for (int count; (count = input.read(block)) != -1; ) {
            remaining(deadline);
            if (count > maximum - output.size()) {
                throw new LakehouseException("workspace response exceeds the body limit");
            }
            output.write(block, 0, count);
        }
        return output.toByteArray();
    }

    private static long retryAfter(HttpResponse response) {
        long maximum = 0;
        for (Header header : response.getHeaders("Retry-After")) {
            String value = header.getValue().trim();
            try {
                long wait =
                        value.matches("[0-9]+")
                                ? Math.multiplyExact(Long.parseLong(value), 1000L)
                                : Duration.between(
                                                Instant.now(),
                                                ZonedDateTime.parse(
                                                                value,
                                                                DateTimeFormatter
                                                                        .RFC_1123_DATE_TIME)
                                                        .toInstant())
                                        .toMillis();
                maximum = Math.max(maximum, wait);
            } catch (NumberFormatException | ArithmeticException ex) {
                return Long.MAX_VALUE;
            } catch (DateTimeException ex) {
                // A malformed header does not replace the bounded local backoff.
            }
        }
        return maximum;
    }

    /**
     * Waits within the operation budget while allowing interruption and client shutdown.
     *
     * <p>Used for provider throttling and known statement polling.
     */
    void pause(long milliseconds, long deadline) throws LakehouseException {
        long nanos = TimeUnit.MILLISECONDS.toNanos(milliseconds);
        if (nanos >= remaining(deadline)) {
            throw new LakehouseException("workspace delay exceeds the operation deadline");
        }
        long end = System.nanoTime() + nanos;
        while (nanos > 0) {
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(nanos, TimeUnit.MILLISECONDS.toNanos(100L)));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new LakehouseException("workspace operation interrupted");
            }
            remaining(deadline);
            nanos = end - System.nanoTime();
        }
    }

    private long remaining(long deadline) throws LakehouseException {
        if (closed || Thread.currentThread().isInterrupted()) {
            throw new LakehouseException("workspace operation interrupted");
        }
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            throw new LakehouseException("workspace operation deadline exceeded");
        }
        return left;
    }

    @Override
    public synchronized void close() {
        closed = true;
        closeSocket(active);
        timers.shutdownNow();
    }

    private static void closeSocket(Socket socket) {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // This connection is never reused.
            }
        }
    }

    /**
     * Keeps a bounded body and the native status for the corresponding workspace operation.
     *
     * <p>Unexpected bodies are omitted from all diagnostics.
     */
    static final class Reply {
        final int status;
        final byte[] bytes;
        final long retryDelay;

        Reply(int status, byte[] bytes, long retryDelay) {
            this.status = status;
            this.bytes = bytes;
            this.retryDelay = retryDelay;
        }
    }
}
