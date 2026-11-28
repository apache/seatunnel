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
package org.apache.seatunnel.connectors.seatunnel.dixa;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonToken;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.cfg.JsonNodeFeature;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.dixa.DixaException.SizeLimit;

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
import java.io.Reader;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipException;

/**
 * Quiet HTTPS reads against the fixed Dixa export host.
 *
 * <p>Redirects are errors. The connector closes the active socket on timeout or cancellation
 * without logging request credentials.
 */
final class DixaHttp implements AutoCloseable {
    private static final MessageConstraints HEADERS =
            MessageConstraints.custom().setMaxLineLength(16384).setMaxHeaderCount(64).build();
    private static final Set<Integer> TRANSIENT = Set.of(408, 429, 500, 502, 503, 504);

    private final DixaConfig config;
    private final ObjectMapper json;
    private final ScheduledThreadPoolExecutor watchdog;

    // Only the reader worker issues requests. Cancellation may close the active TLS socket.
    private volatile boolean closed;
    private Socket active;
    private boolean attempted;
    private long previousAttempt;

    // Connector-private trust configuration applies only to this reader's socket factory.
    private final SSLSocketFactory tlsFactory;

    DixaHttp(DixaConfig config) {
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
                        .configure(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES, false);
        watchdog =
                new ScheduledThreadPoolExecutor(
                        1,
                        task -> {
                            Thread thread = new Thread(task, "dixa-https-deadline");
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
     * <p>Each attempt sends the same immutable time range to the export endpoint.
     */
    Window request(DixaSplit range, long deadline) throws InterruptedException {
        for (int attempt = 0; ; attempt++) {
            if (attempted) {
                delay(
                        TimeUnit.MILLISECONDS.toNanos(config.minInterval)
                                - (System.nanoTime() - previousAttempt),
                        deadline);
            }
            long retryHint;
            String reason;
            try {
                return exchange(range, deadline);
            } catch (Retry ex) {
                retryHint = ex.delay;
                if (ex.status == 429 && retryHint == 0) {
                    retryHint = 60000L;
                }
                reason = "HTTP " + ex.status;
            } catch (CharacterCodingException ex) {
                throw failure("invalid UTF-8 response");
            } catch (ZipException ex) {
                throw failure("invalid gzip response");
            } catch (JsonProcessingException ex) {
                if (ex.getCause() instanceof SizeLimit) {
                    throw (SizeLimit) ex.getCause();
                }
                if (ex.getCause() instanceof CharacterCodingException) {
                    throw failure("invalid UTF-8 response");
                }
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

    private Window exchange(DixaSplit range, long deadline)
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
            previousAttempt = System.nanoTime();
            attempted = true;
            String host = DixaConfig.HOST;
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
                String path =
                        "/v1/conversation_export?updated_after="
                                + (range.from - 1)
                                + "&updated_before="
                                + range.to;
                BasicHttpRequest request = new BasicHttpRequest("GET", path);
                request.addHeader("Authorization", "Bearer " + config.token);
                request.addHeader("Host", host);
                request.addHeader("User-Agent", "Apache-SeaTunnel-Dixa");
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
                if (status == 413) {
                    throw new SizeLimit("HTTP 413");
                }
                if (status != 200) {
                    throw failure("HTTP " + status);
                }
                checkContentType(response);
                return body(response, range, expires);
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
                        || mediaType.startsWith("application/") && mediaType.endsWith("+json"))) {
            throw failure("unexpected HTTPS response media type");
        }
    }

    private Window body(HttpResponse response, DixaSplit range, long deadline)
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
        if (entity.getContentLength() > config.maxBytes) {
            throw new SizeLimit("wire response exceeds max_response_bytes");
        }
        InputStream wire = new ByteLimit(entity.getContent(), config.maxBytes, "wire");
        try (InputStream decoded = gzip ? new GZIPInputStream(wire) : wire;
                Reader text =
                        new InputStreamReader(
                                new ByteLimit(decoded, config.maxBytes, "decoded"),
                                StandardCharsets.UTF_8.newDecoder())) {
            Window result = parse(text, range, deadline);
            if (gzip && wire.read() != -1) {
                throw failure("unexpected bytes after gzip response");
            }
            remaining(deadline);
            return result;
        }
    }

    /**
     * Parses one conversation at a time while retaining a bounded validated result.
     *
     * <p>Nothing is published until native array EOF, identity and cursor checks succeed.
     */
    private Window parse(Reader text, DixaSplit range, long deadline)
            throws IOException, InterruptedException {
        List<SeaTunnelRow> rows = new ArrayList<>();
        Set<Long> ids = new HashSet<>();
        MessageDigest digest = DixaConfig.digest();
        try (JsonParser parser = json.getFactory().createParser(text)) {
            if (parser.nextToken() != JsonToken.START_ARRAY) {
                throw failure("expected a native JSON conversation array");
            }
            for (JsonToken token; (token = parser.nextToken()) != JsonToken.END_ARRAY; ) {
                remaining(deadline);
                if (token != JsonToken.START_OBJECT) {
                    throw failure("invalid JSON conversation record");
                }
                if (ids.size() == config.maxRecords) {
                    throw new SizeLimit("response exceeds max_records_per_window");
                }
                JsonNode record = json.readTree(parser);
                long id = conversationId(record);
                if (!ids.add(id)) {
                    throw failure("duplicate conversation id in export window");
                }
                long updated = updatedAt(record);
                if (updated < range.from - 1 || updated > range.to) {
                    throw failure("conversation updated_at is outside the requested wire interval");
                }
                String raw = record.toString();
                digest.update(raw.getBytes(StandardCharsets.UTF_8));
                digest.update((byte) '\n');
                if (updated >= range.from && updated < range.to) {
                    SeaTunnelRow row = new SeaTunnelRow(new Object[] {id, updated, raw});
                    row.setTableId(TablePath.DEFAULT.getFullName());
                    rows.add(row);
                }
            }
            if (parser.nextToken() != null) {
                throw failure("trailing JSON after conversation export array");
            }
        }
        return new Window(List.copyOf(rows), DixaConfig.render(digest.digest()));
    }

    private static long conversationId(JsonNode record) {
        JsonNode id = record.path("id");
        if (!id.isIntegralNumber() || !id.canConvertToLong() || id.longValue() < 0) {
            throw failure("invalid numeric conversation id");
        }
        return id.longValue();
    }

    private static long updatedAt(JsonNode record) {
        JsonNode updated = record.path("updated_at");
        if (!updated.isNumber()) {
            throw failure("conversation lacks an exact updated_at millisecond");
        }
        try {
            return updated.decimalValue().longValueExact();
        } catch (ArithmeticException ex) {
            throw failure("conversation lacks an exact updated_at millisecond");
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
            throw new InterruptedException("Dixa source closed");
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

    private static DixaException failure(String reason) {
        return new DixaException(reason);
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
     * Bounds wire or decoded bytes independently of JSON parser buffering.
     *
     * <p>The enclosing HTTPS call owns the socket and closes it without consuming extra entity
     * bytes after a rejected response.
     */
    private static final class ByteLimit extends FilterInputStream {
        private final int limit;
        private final String kind;
        private int count;

        ByteLimit(InputStream body, int limit, String kind) {
            super(body);
            this.limit = limit;
            this.kind = kind;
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
                throw new SizeLimit(kind + " response exceeds max_response_bytes");
            }
        }

        @Override
        public void close() {
            // The HTTPS call closes instead of draining the entity.
        }
    }
    /**
     * Holds one fully verified conversation response until the collector publishes its suffix.
     *
     * <p>The fingerprint includes boundary records even though they are excluded from output.
     */
    static final class Window {
        final List<SeaTunnelRow> rows;
        final String digest;

        Window(List<SeaTunnelRow> rows, String digest) {
            this.rows = rows;
            this.digest = digest;
        }
    }
}
