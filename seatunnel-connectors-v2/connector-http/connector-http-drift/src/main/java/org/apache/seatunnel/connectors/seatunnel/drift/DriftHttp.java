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
package org.apache.seatunnel.connectors.seatunnel.drift;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.cfg.JsonNodeFeature;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpException;
import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.ParseException;
import org.apache.http.config.MessageConstraints;
import org.apache.http.entity.ContentType;
import org.apache.http.impl.DefaultBHttpClientConnection;
import org.apache.http.message.BasicHttpRequest;
import org.apache.http.protocol.HttpCoreContext;
import org.apache.http.protocol.HttpRequestExecutor;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipException;

/**
 * Quiet HTTPS reads against the fixed Drift API origins.
 *
 * <p>Redirects are errors. The connector closes the active socket on timeout or cancellation
 * without logging request credentials.
 */
final class DriftHttp implements AutoCloseable {
    private static final MessageConstraints HEADERS =
            MessageConstraints.custom().setMaxLineLength(16384).setMaxHeaderCount(64).build();
    private static final int MAX_JSON_TOKENS = 750_000;
    private static final Set<Integer> TRANSIENT = Set.of(408, 429, 500, 502, 503, 504);

    private final DriftConfig config;
    private final ObjectMapper json;
    private final ScheduledThreadPoolExecutor watchdog;

    // Only the reader worker issues requests. Cancellation may close the active TLS socket.
    private volatile boolean closed;
    private Socket active;
    private boolean requestStarted;
    private long lastAttempt;

    // Connector-private trust configuration applies only to this reader's socket factory.
    private final SSLSocketFactory tlsFactory;

    DriftHttp(DriftConfig config) {
        this.config = config;
        tlsFactory = config.socketFactory();
        JsonFactory factory =
                new JsonFactory()
                        .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                        .setStreamReadConstraints(
                                StreamReadConstraints.builder()
                                        .maxNestingDepth(90)
                                        .maxNumberLength(500)
                                        .maxStringLength(config.maxBytes)
                                        .build());
        json =
                new ObjectMapper(factory)
                        .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
                        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                        .configure(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES, false);
        watchdog =
                new ScheduledThreadPoolExecutor(
                        1,
                        task -> {
                            Thread thread = new Thread(task, "drift-https-deadline");
                            thread.setDaemon(true);
                            return thread;
                        });
        watchdog.setRemoveOnCancelPolicy(true);
    }

    long deadline() {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.operationTimeout);
    }

    /**
     * Bounds a logical exchange across retries, throttling and attempt deadlines.
     *
     * <p>Only documented resource list GETs are retried.
     */
    Reply request(DriftResource resource, String target, long deadline)
            throws InterruptedException {
        int throttles = 0;
        for (int attempt = 0; ; attempt++) {
            long retryHint;
            String reason;
            try {
                pace(deadline);
                return exchange(resource, target, deadline);
            } catch (Retry ex) {
                retryHint = ex.delay;
                if (ex.status == 429 && retryHint == 0) {
                    retryHint = 1000L << Math.min(throttles++, 5);
                }
                reason = "HTTP " + ex.status;
            } catch (ZipException ex) {
                throw failure("invalid gzip response");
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
            if (backoff > config.retryDelay) {
                throw failure("server retry delay exceeds max_retry_delay_ms");
            }
            delay(TimeUnit.MILLISECONDS.toNanos(backoff), deadline);
        }
    }

    private Reply exchange(DriftResource resource, String target, long deadline)
            throws IOException, HttpException, InterruptedException, Retry {
        long attemptTime =
                Math.min(remaining(deadline), TimeUnit.MILLISECONDS.toNanos(config.requestTimeout));
        long expires = System.nanoTime() + attemptTime;
        Socket raw = new Socket(Proxy.NO_PROXY);
        ScheduledFuture<?> abort = null;
        boolean successfulResponse = false;
        try {
            synchronized (this) {
                remaining(expires);
                active = raw;
                abort =
                        watchdog.schedule(
                                () -> closeSocket(raw), attemptTime, TimeUnit.NANOSECONDS);
            }
            int timeout = (int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(attemptTime));
            String host = resource.host;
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
                HttpRequest request = new BasicHttpRequest("GET", target);
                request.addHeader("Authorization", "Bearer " + config.token);
                request.addHeader("Host", host);
                request.addHeader("User-Agent", "Apache-SeaTunnel-Drift");
                request.addHeader("Accept", "application/json");
                request.addHeader("Accept-Encoding", "gzip");
                request.addHeader("Connection", "close");
                wire.bind(socket);
                HttpResponse response =
                        new HttpRequestExecutor().execute(request, wire, HttpCoreContext.create());
                int status = response.getStatusLine().getStatusCode();
                if (TRANSIENT.contains(status)) {
                    throw new Retry(status, retryAfter(response));
                }
                if (status != 200) {
                    throw resource.failure("HTTP " + status);
                }
                successfulResponse = true;
                checkContentType(response);
                List<String> links = new ArrayList<>();
                if (resource == DriftResource.CONTACTS) {
                    for (Header link : response.getHeaders("Link")) {
                        links.add(link.getValue());
                    }
                }
                return new Reply(body(response, expires, config.maxBytes), links);
            }
        } catch (ZipException | JsonProcessingException ex) {
            throw ex;
        } catch (IOException ex) {
            if (successfulResponse) {
                remaining(expires);
                throw failure("incomplete HTTPS response body");
            }
            throw ex;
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
        if (types.length != 1) {
            throw failure("unexpected HTTPS response media type");
        }
        ContentType type;
        try {
            type = ContentType.parse(types[0].getValue());
        } catch (ParseException | IllegalArgumentException ex) {
            throw failure("unsupported HTTPS JSON charset or media type");
        }
        String mediaType = type.getMimeType().toLowerCase(Locale.ROOT);
        if (!("application/json".equals(mediaType)
                || mediaType.startsWith("application/") && mediaType.endsWith("+json"))) {
            throw failure("unexpected HTTPS response media type");
        }
        if (type.getCharset() != null && !StandardCharsets.UTF_8.equals(type.getCharset())) {
            throw failure("unsupported HTTPS JSON charset");
        }
    }

    private JsonNode body(HttpResponse response, long deadline, int limit)
            throws IOException, InterruptedException {
        HttpEntity entity = response.getEntity();
        if (entity == null) {
            throw failure("missing HTTPS response body");
        }
        Header[] encodings = response.getHeaders("Content-Encoding");
        boolean gzip =
                encodings.length == 1 && "gzip".equalsIgnoreCase(encodings[0].getValue().trim());
        if (encodings.length > 0
                && !(gzip
                        || encodings.length == 1
                                && "identity".equalsIgnoreCase(encodings[0].getValue().trim()))) {
            throw failure("unsupported HTTPS content encoding");
        }
        if (entity.getContentLength() > limit) {
            throw failure("wire response exceeds max_response_bytes");
        }
        InputStream wire = new WireLimit(entity.getContent(), limit);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        byte[] block = new byte[8192];
        try (InputStream input = gzip ? new GZIPInputStream(wire) : wire) {
            for (int n; (n = input.read(block)) != -1; ) {
                remaining(deadline);
                if (n > limit - output.size()) {
                    throw failure("decoded response exceeds max_response_bytes");
                }
                output.write(block, 0, n);
            }
            // A gzip member can finish while the HTTP entity still has unread wire bytes.
            if (gzip && wire.read() != -1) {
                throw failure("unexpected bytes after gzip response");
            }
        }
        String decoded;
        try {
            decoded =
                    StandardCharsets.UTF_8
                            .newDecoder()
                            .decode(ByteBuffer.wrap(output.toByteArray()))
                            .toString();
        } catch (CharacterCodingException ex) {
            throw failure("invalid UTF-8 response");
        }
        try (JsonParser parser = json.getFactory().createParser(decoded)) {
            int tokens = 0;
            while (parser.nextToken() != null) {
                if (++tokens > MAX_JSON_TOKENS) {
                    throw failure("JSON token limit exceeded");
                }
                if ((tokens & 1023) == 0) {
                    remaining(deadline);
                }
            }
        }
        JsonNode root = json.readTree(decoded);
        remaining(deadline);
        if (root == null) {
            throw failure("missing JSON response");
        }
        return root;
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

    private void pace(long deadline) throws InterruptedException {
        if (requestStarted) {
            long nanos =
                    TimeUnit.MILLISECONDS.toNanos(config.minInterval)
                            - (System.nanoTime() - lastAttempt);
            if (nanos > 0) {
                delay(nanos, deadline);
            }
        }
        requestStarted = true;
        lastAttempt = System.nanoTime();
    }

    private void delay(long nanos, long deadline) throws InterruptedException {
        if (nanos >= remaining(deadline)) {
            throw failure("retry delay exceeds the operation deadline");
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
            throw new InterruptedException("Drift source closed");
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

    private static DriftException failure(String reason) {
        return new DriftException(reason);
    }

    /**
     * Retains JSON and the contact list's HTTP continuation metadata.
     *
     * <p>Provider headers remain internal to the reader.
     */
    static final class Reply {
        final JsonNode json;
        final List<String> links;

        Reply(JsonNode json, List<String> links) {
            this.json = json;
            this.links = List.copyOf(links);
        }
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
     * Bounds the compressed wire bytes independently of decoded JSON.
     *
     * <p>The enclosing HTTPS call owns the socket and closes it without consuming extra entity
     * bytes after a rejected response.
     */
    private static final class WireLimit extends FilterInputStream {
        private final int limit;
        private int count;

        WireLimit(InputStream body, int limit) {
            super(body);
            this.limit = limit;
        }

        @Override
        public int read() throws IOException {
            int value = in.read();
            if (value != -1) {
                check(1);
            }
            return value;
        }

        @Override
        public int read(byte[] data, int offset, int length) throws IOException {
            int read = in.read(data, offset, length);
            if (read > 0) {
                check(read);
            }
            return read;
        }

        private void check(int read) {
            count += read;
            if (count > limit) {
                throw failure("wire response exceeds max_response_bytes");
            }
        }

        @Override
        public void close() {
            // The HTTPS call closes instead of draining the entity.
        }
    }
}
