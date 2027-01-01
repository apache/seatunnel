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
package org.apache.seatunnel.connectors.seatunnel.curve;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpException;
import org.apache.http.HttpResponse;
import org.apache.http.config.MessageConstraints;
import org.apache.http.impl.DefaultBHttpClientConnection;
import org.apache.http.message.BasicHttpRequest;
import org.apache.http.protocol.HttpCoreContext;
import org.apache.http.protocol.HttpRequestExecutor;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.InterruptedIOException;
import java.io.Reader;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipException;

/**
 * Quiet HTTPS reads against the fixed public or Pro DefiLlama origin.
 *
 * <p>Redirects are errors. The connector closes the active socket on timeout or cancellation
 * without logging request credentials.
 */
final class CurveHttp implements AutoCloseable {
    private static final MessageConstraints HEADERS =
            MessageConstraints.custom().setMaxLineLength(16384).setMaxHeaderCount(64).build();
    private static final int ERROR_BODY_LIMIT = 4096;
    private static final Set<Integer> TRANSIENT = Set.of(408, 429, 500, 502, 503, 504);

    private final CurveConfig config;
    private final CurveJson json;
    private final ScheduledThreadPoolExecutor watchdog;

    // Only the reader worker issues requests. Cancellation may close the active TLS socket.
    private volatile boolean closed;
    private Socket active;

    // Connector-private trust configuration applies only to this reader's socket factory.
    private final SSLSocketFactory tlsFactory;

    CurveHttp(CurveConfig config) {
        this.config = config;
        tlsFactory = config.socketFactory();
        json = new CurveJson(config.recordLimit);
        watchdog =
                new ScheduledThreadPoolExecutor(
                        1,
                        task -> {
                            Thread thread = new Thread(task, "curve-https-deadline");
                            thread.setDaemon(true);
                            return thread;
                        });
        watchdog.setRemoveOnCancelPolicy(true);
    }

    long deadline() {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.operationTimeout);
    }

    /**
     * Reads the entire protocol document within a shared deadline and finite retry budget.
     *
     * <p>The selected record remains private until decoding and EOF validation succeed.
     */
    String request(long deadline) throws InterruptedException {
        for (int attempt = 0; ; attempt++) {
            long retryHint;
            String reason;
            try {
                return exchange(deadline);
            } catch (Retry ex) {
                retryHint = ex.delay;
                if (ex.status == 429 && retryHint == 0) {
                    retryHint = 1000L << attempt;
                }
                reason = "HTTP " + ex.status;
            } catch (ZipException ex) {
                throw failure("invalid gzip response");
            } catch (CharacterCodingException ex) {
                throw failure("invalid UTF-8 response");
            } catch (JsonProcessingException ex) {
                throw failure("invalid JSON response");
            } catch (HttpException ex) {
                throw failure("malformed HTTP response");
            } catch (IOException ex) {
                remaining(deadline);
                retryHint = 0;
                reason = "HTTPS I/O failure or attempt timeout";
            }
            if (attempt >= config.retries) {
                throw failure(reason + " after " + (attempt + 1) + " attempts");
            }
            long backoff = Math.max(retryHint, Math.min(5000, 250L << attempt));
            if (backoff > config.maxRetryDelay) {
                throw failure("server retry delay exceeds max_retry_delay_ms");
            }
            delay(TimeUnit.MILLISECONDS.toNanos(backoff), deadline);
        }
    }

    private String exchange(long deadline)
            throws IOException, HttpException, InterruptedException, Retry {
        long attemptTime =
                Math.min(remaining(deadline), TimeUnit.MILLISECONDS.toNanos(config.requestTimeout));
        long expires = System.nanoTime() + attemptTime;
        Socket raw = new Socket(Proxy.NO_PROXY);
        ScheduledFuture<?> abort = null;
        try {
            synchronized (this) {
                remaining(expires);
                active = raw;
                abort =
                        watchdog.schedule(
                                () -> closeSocket(raw), attemptTime, TimeUnit.NANOSECONDS);
            }
            int timeout = (int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(attemptTime));
            String host = config.host;
            int port = 443;
            raw.connect(
                    new InetSocketAddress(host, port), Math.min(timeout, config.connectTimeout));
            raw.setSoTimeout(timeout);
            try (SSLSocket socket = (SSLSocket) tlsFactory.createSocket(raw, host, port, true);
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
                    throw failure("HTTPS certificate verification or negotiation failed");
                }
                BasicHttpRequest request = new BasicHttpRequest("GET", config.endpoint);
                if (config.accessKey != null) {
                    request.addHeader("x-api-key", config.accessKey);
                }
                request.addHeader("Host", host);
                request.addHeader("User-Agent", "Apache-SeaTunnel-Curve");
                request.addHeader("Accept", "application/json");
                request.addHeader("Accept-Encoding", "gzip");
                request.addHeader("Connection", "close");
                wire.bind(socket);
                HttpResponse response =
                        new HttpRequestExecutor().execute(request, wire, HttpCoreContext.create());
                int status = response.getStatusLine().getStatusCode();
                if (status == 500
                        && config.accessKey != null
                        && rejectedProKey(response, expires)) {
                    throw failure("Pro API key was rejected");
                }
                if (TRANSIENT.contains(status)) {
                    throw new Retry(status, retryAfter(response));
                }
                if (status != 200) {
                    throw new CurveException(status);
                }
                checkContentType(response);
                String record = body(response, expires, config.responseLimit, json::select);
                remaining(expires);
                return record;
            }
        } finally {
            closeSocket(raw);
            if (abort != null) {
                abort.cancel(false);
            }
            synchronized (this) {
                active = null;
            }
        }
    }

    private static void checkContentType(HttpResponse response) {
        Header[] types = response.getHeaders("Content-Type");
        if (types.length == 0) {
            return;
        }
        String mediaType = types[0].getValue().split(";", 2)[0].trim().toLowerCase(Locale.ROOT);
        if (types.length != 1
                || !("application/json".equals(mediaType)
                        || "application/vnd.api+json".equals(mediaType))) {
            throw failure("unexpected HTTPS response media type");
        }
    }

    private boolean rejectedProKey(HttpResponse response, long deadline) {
        try {
            return body(
                    response,
                    deadline,
                    Math.min(config.responseLimit, ERROR_BODY_LIMIT),
                    json::rejectedProKey);
        } catch (IOException | CurveException ex) {
            // An unrecognized error envelope remains eligible for the normal HTTP 500 policy.
            return false;
        }
    }

    private <T> T body(HttpResponse response, long deadline, int limit, ResponseParser<T> parser)
            throws IOException {
        HttpEntity entity = response.getEntity();
        if (entity == null) {
            throw failure("missing HTTPS response body");
        }
        if (entity.getContentLength() > limit) {
            throw failure("wire response exceeds max_response_bytes");
        }
        Header[] encodings = response.getHeaders("Content-Encoding");
        boolean gzip =
                encodings.length == 1 && "gzip".equalsIgnoreCase(encodings[0].getValue().trim());
        if (encodings.length > 0
                && !gzip
                && !(encodings.length == 1
                        && "identity".equalsIgnoreCase(encodings[0].getValue().trim()))) {
            throw failure("unsupported HTTPS content encoding");
        }
        InputStream wire = new InputLimit(entity.getContent(), limit, deadline, "wire");
        try (InputStream payload = gzip ? new GZIPInputStream(wire) : wire;
                Reader reader =
                        new InputStreamReader(
                                new InputLimit(payload, limit, deadline, "decoded"),
                                StandardCharsets.UTF_8.newDecoder())) {
            return parser.parse(reader);
        }
    }

    private static long retryAfter(HttpResponse response) {
        long maximum = 0;
        for (Header header : response.getHeaders("Retry-After")) {
            String value = header.getValue().trim();
            try {
                if (value.matches("[0-9]+")) {
                    maximum = Math.max(maximum, Math.multiplyExact(Long.parseLong(value), 1000));
                } else {
                    long delay =
                            Duration.between(
                                            Instant.now(),
                                            ZonedDateTime.parse(
                                                            value,
                                                            DateTimeFormatter.RFC_1123_DATE_TIME)
                                                    .toInstant())
                                    .toMillis();
                    maximum = Math.max(maximum, delay);
                }
            } catch (NumberFormatException | ArithmeticException ex) {
                return Long.MAX_VALUE;
            } catch (DateTimeException ex) {
                // A malformed HTTP-date does not replace the bounded exponential backoff.
            }
        }
        return maximum;
    }

    private void delay(long nanos, long deadline) throws InterruptedException {
        if (nanos >= remaining(deadline)) {
            throw failure("retry or pacing delay exceeds the operation deadline");
        }
        while (nanos > 0) {
            long started = System.nanoTime();
            TimeUnit.NANOSECONDS.sleep(Math.min(nanos, TimeUnit.MILLISECONDS.toNanos(100)));
            remaining(deadline);
            nanos -= System.nanoTime() - started;
        }
    }

    long remaining(long deadline) throws InterruptedException {
        if (closed || Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Curve source closed");
        }
        long nanos = deadline - System.nanoTime();
        if (nanos <= 0) {
            throw failure("HTTPS operation deadline exceeded");
        }
        return nanos;
    }

    @Override
    public synchronized void close() {
        closed = true;
        closeSocket(active);
        watchdog.shutdownNow();
    }

    private static void closeSocket(Socket raw) {
        if (raw != null) {
            try {
                raw.close();
            } catch (IOException ignored) {
                // The closed socket will never be reused.
            }
        }
    }

    private static CurveException failure(String reason) {
        return new CurveException(reason);
    }

    /**
     * Reads decoded UTF-8 with the bounds of the relevant response.
     *
     * <p>Success and error parsing share the same transport lifetime.
     */
    @FunctionalInterface
    private interface ResponseParser<T> {
        T parse(Reader input) throws IOException;
    }

    /**
     * Carries only the status and bounded retry information.
     *
     * <p>No provider headers or response strings reach caller diagnostics.
     */
    private static final class Retry extends Exception {
        private static final long serialVersionUID = 1L;
        final int status;
        final long delay;

        Retry(int status, long delay) {
            this.status = status;
            this.delay = delay;
        }
    }

    /**
     * Enforces streaming input byte and elapsed-time bounds.
     *
     * <p>The enclosing HTTPS call owns the socket and closes it without consuming extra entity
     * bytes after a rejected response.
     */
    private static final class InputLimit extends FilterInputStream {
        private final int limit;
        private final long deadline;
        private final String kind;
        private int count;

        InputLimit(InputStream body, int limit, long deadline, String kind) {
            super(body);
            this.limit = limit;
            this.deadline = deadline;
            this.kind = kind;
        }

        @Override
        public int read() throws IOException {
            checkDeadline();
            int value = in.read();
            if (value != -1) {
                check(1);
            }
            return value;
        }

        @Override
        public int read(byte[] data, int offset, int length) throws IOException {
            checkDeadline();
            int read = in.read(data, offset, length);
            if (read > 0) {
                check(read);
            }
            return read;
        }

        private void check(int read) {
            count += read;
            if (count > limit) {
                throw failure(kind + " response exceeds max_response_bytes");
            }
        }

        private void checkDeadline() throws InterruptedIOException {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedIOException("Curve read was canceled");
            }
            if (deadline - System.nanoTime() <= 0) {
                throw new InterruptedIOException("Curve response attempt expired");
            }
        }

        @Override
        public void close() {
            // The HTTPS call closes instead of draining the entity.
        }
    }
}
