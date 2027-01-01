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
package org.apache.seatunnel.e2e.connector.curve;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

import java.io.ByteArrayOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyStore;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.Deflater;
import java.util.zip.GZIPOutputStream;

/**
 * Serves independent public and Pro protocol documents, including large streaming JSON bodies.
 *
 * <p>The production hostname resolves to this loopback peer only in the owned engine container.
 * Native paths and key placement are literal fixture contracts. Large irrelevant arrays stream
 * without allocating a full response in the peer or importing production parsing helpers.
 */
public final class CurvePeer {
    static final String HOST = "api.llama.fi";
    static final String PRO = "pro-api.llama.fi";
    static final String SECRET = "synthetic-curve-key+/=";
    static final String PASSWORD = "test-only-curve-keystore-password";
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Path directory;
    private final Map<String, AtomicInteger> indices = new ConcurrentHashMap<>();

    private CurvePeer(Path directory) {
        this.directory = directory;
    }

    /**
     * Starts a container-local HTTPS peer and stops when its owner writes a shutdown marker.
     *
     * <p>The test CA is passed explicitly to the source and never changes the machine trust store.
     */
    public static void main(String[] args) throws Exception {
        CurvePeer peer = new CurvePeer(Path.of(args[0]));
        ExecutorService threads = Executors.newCachedThreadPool();
        String selected = "trusted";
        HttpsServer server = peer.start(selected, threads);
        try {
            Files.writeString(peer.directory.resolve("ready"), "ready");
            while (!Files.exists(peer.directory.resolve("stop"))) {
                Path selection = peer.directory.resolve("identity");
                String desired =
                        Files.exists(selection) ? Files.readString(selection).trim() : "trusted";
                if (!selected.equals(desired)) {
                    server.stop(0);
                    server = peer.start(desired, threads);
                    selected = desired;
                    Files.writeString(peer.directory.resolve("identity-ready"), selected);
                }
                Thread.sleep(25L);
            }
        } finally {
            server.stop(0);
            threads.shutdownNow();
        }
    }

    private HttpsServer start(String identity, ExecutorService threads) throws Exception {
        if (!identity.equals("trusted") && !identity.equals("wrong-name")) {
            throw new IllegalArgumentException("Unknown owned peer certificate");
        }
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(directory.resolve(identity + ".p12"))) {
            keys.load(input, PASSWORD.toCharArray());
        }
        KeyManagerFactory manager =
                KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        manager.init(keys, PASSWORD.toCharArray());
        SSLContext tls = SSLContext.getInstance("TLS");
        tls.init(manager.getKeyManagers(), null, null);
        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 443), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(tls));
        server.setExecutor(threads);
        server.createContext("/", this::handle);
        server.start();
        return server;
    }

    private void handle(HttpExchange exchange) throws IOException {
        String name = Files.readString(directory.resolve("active")).trim();
        try {
            JsonNode script = JSON.readTree(Files.readString(directory.resolve(name + ".json")));
            int index =
                    indices.computeIfAbsent(name, ignored -> new AtomicInteger()).getAndIncrement();
            if (index >= script.size()) {
                reject(exchange, name, "unexpected request");
                return;
            }
            JsonNode step = script.get(index);
            String expectedHost = step.path("pro").asBoolean(false) ? PRO : HOST;
            if (!"GET".equals(exchange.getRequestMethod())
                    || exchange.getRequestBody().readNBytes(1).length != 0
                    || !expectedHost.equals(exchange.getRequestHeaders().getFirst("Host"))
                    || (step.path("pro").asBoolean(false)
                            ? !SECRET.equals(exchange.getRequestHeaders().getFirst("x-api-key"))
                            : exchange.getRequestHeaders().containsKey("x-api-key"))
                    || exchange.getRequestHeaders().containsKey("Authorization")
                    || exchange.getRequestHeaders().containsKey("Cookie")
                    || !(step.path("pro").asBoolean(false)
                                    ? "/api/protocol/curve-finance"
                                    : "/protocol/curve-finance")
                            .equals(exchange.getRequestURI().getRawPath())
                    || exchange.getRequestURI().getRawQuery() != null) {
                reject(
                        exchange,
                        name,
                        "native endpoint or key isolation mismatch at step " + index);
                return;
            }
            append(
                    name,
                    ".requests",
                    index + " " + expectedHost + " " + exchange.getRequestURI().getRawPath());
            append(name, ".times", Long.toString(System.currentTimeMillis()));
            if (step.path("mode").asText().equals("disconnect")) {
                exchange.close();
                return;
            }
            for (String header : new String[] {"Retry-After", "Link", "X-Rate-Limit-Reset"}) {
                if (step.has(header)) {
                    exchange.getResponseHeaders().set(header, step.path(header).asText());
                }
            }
            if (step.has("delay_ms")) {
                try {
                    Thread.sleep(step.path("delay_ms").asLong());
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
            }
            int status = step.path("status").asInt(200);
            if (step.has("retry_after_date_seconds")) {
                exchange.getResponseHeaders()
                        .set(
                                "Retry-After",
                                ZonedDateTime.now(ZoneOffset.UTC)
                                        .plusSeconds(step.path("retry_after_date_seconds").asInt())
                                        .format(DateTimeFormatter.RFC_1123_DATE_TIME));
            }
            String mode = step.path("mode").asText("json");
            if (mode.equals("redirect")) {
                exchange.getResponseHeaders().set("Location", "https://curve-trap.invalid/private");
                exchange.sendResponseHeaders(status, -1);
                return;
            }
            if (mode.equals("large") || mode.equals("large_gzip")) {
                large(exchange, name, step, mode.equals("large_gzip"));
                return;
            }
            byte[] body =
                    step.has("bytes")
                            ? Base64.getDecoder().decode(step.path("bytes").asText())
                            : step.path("response").asText().getBytes(StandardCharsets.UTF_8);
            if (mode.equals("partial") || mode.equals("trickle")) {
                stream(exchange, name, body, mode.equals("partial"));
                return;
            }
            if (mode.equals("gzip")
                    || mode.equals("stored_gzip")
                    || mode.equals("bad_gzip")
                    || mode.equals("truncated_gzip")) {
                ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                try (GZIPOutputStream gzip =
                        mode.equals("stored_gzip")
                                ? new StoredGzip(buffer)
                                : new GZIPOutputStream(buffer)) {
                    gzip.write(body);
                }
                body = buffer.toByteArray();
                if (mode.equals("bad_gzip")) body[body.length - 8] ^= 1;
                if (mode.equals("truncated_gzip")) body = Arrays.copyOf(body, body.length - 4);
                exchange.getResponseHeaders().set("Content-Encoding", "gzip");
            }
            if (step.has("encoding")) {
                exchange.getResponseHeaders()
                        .set("Content-Encoding", step.path("encoding").asText());
            }
            exchange.getResponseHeaders()
                    .set(
                            "Content-Type",
                            step.path("mime").asText("application/json; charset=utf-8"));
            append(
                    name,
                    ".sizes",
                    body.length
                            + " "
                            + (step.has("bytes")
                                    ? Base64.getDecoder().decode(step.path("bytes").asText()).length
                                    : step.path("response")
                                            .asText()
                                            .getBytes(StandardCharsets.UTF_8)
                                            .length));
            exchange.sendResponseHeaders(
                    status,
                    body.length == 0
                            ? -1
                            : step.path("chunked").asBoolean(false) ? 0 : body.length);
            if (body.length != 0) {
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(body);
                }
            }
        } catch (IllegalArgumentException invalid) {
            reject(exchange, name, "invalid request encoding");
        } finally {
            exchange.close();
        }
    }

    private void large(HttpExchange exchange, String name, JsonNode step, boolean gzip)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        if (gzip) exchange.getResponseHeaders().set("Content-Encoding", "gzip");
        exchange.sendResponseHeaders(200, 0);
        CountedOutput wire = new CountedOutput(exchange.getResponseBody());
        OutputStream encoded = gzip ? new GZIPOutputStream(wire) : wire;
        CountedOutput decoded = new CountedOutput(encoded);
        String selected =
                "\"chainTvls\":{\"Plume Mainnet\":" + step.path("record").asText("{}") + "}";
        boolean first = step.path("selected_first").asBoolean(true);
        try (OutputStream output = decoded) {
            output.write(
                    (first ? "{" + selected + ",\"ignored\":[" : "{\"ignored\":[")
                            .getBytes(StandardCharsets.UTF_8));
            byte[] chunk = ("\"" + "x".repeat(1024) + "\"").getBytes(StandardCharsets.UTF_8);
            int count = step.path("padding_chunks").asInt(32768);
            for (int i = 0; i < count; i++) {
                if (i != 0) output.write(',');
                output.write(chunk);
            }
            output.write((first ? "]}" : "]," + selected + "}").getBytes(StandardCharsets.UTF_8));
        } catch (IOException cancelled) {
            append(name, ".disconnect", Long.toString(System.currentTimeMillis()));
        }
        append(name, ".sizes", wire.count + " " + decoded.count);
    }

    /**
     * Counts actual wire or decoded fixture bytes without buffering the response.
     *
     * <p>Independent limits can be checked even for multi-megabyte skipped arrays.
     */
    private static final class CountedOutput extends FilterOutputStream {
        long count;

        CountedOutput(OutputStream output) {
            super(output);
        }

        @Override
        public void write(int value) throws IOException {
            out.write(value);
            count++;
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            out.write(bytes, offset, length);
            count += length;
        }
    }

    /**
     * Emits legal stored DEFLATE blocks whose wire length exceeds decoded length.
     *
     * <p>This isolates the wire budget from the decoded response budget.
     */
    private static final class StoredGzip extends GZIPOutputStream {
        StoredGzip(OutputStream output) throws IOException {
            super(output);
            def.setLevel(Deflater.NO_COMPRESSION);
        }
    }

    private void stream(HttpExchange exchange, String name, byte[] body, boolean partial)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(200, 0);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(body.length == 0 ? '{' : body[0]);
            output.flush();
            append(name, ".started", Long.toString(System.currentTimeMillis()));
            if (partial) {
                if (release(name)) {
                    output.write(body, 1, body.length - 1);
                }
            } else {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
                while (System.nanoTime() - deadline < 0) {
                    output.write(' ');
                    output.flush();
                    Thread.sleep(50L);
                }
            }
        } catch (IOException closed) {
            append(name, ".disconnect", Long.toString(System.currentTimeMillis()));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean release(String name) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        try {
            while (!Files.exists(directory.resolve(name + ".release"))) {
                if (Files.exists(directory.resolve("stop")) || System.nanoTime() - deadline >= 0) {
                    return false;
                }
                Thread.sleep(25L);
            }
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void reject(HttpExchange exchange, String name, String reason) throws IOException {
        append(name, ".invalid", reason);
        exchange.sendResponseHeaders(500, -1);
    }

    private void append(String name, String suffix, String value) throws IOException {
        Files.writeString(
                directory.resolve(name + suffix),
                value + "\n",
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
    }
}
