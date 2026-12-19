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
package org.apache.seatunnel.e2e.connector.deepset;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.zip.GZIPOutputStream;

/**
 * Serves native Deepset upload, workspace and ownership responses over real TLS.
 *
 * <p>The configured hostname resolves to the loopback peer only in the owned engine container.
 * Literal path/query expectations come from provider contracts, not connector resource classes.
 */
public final class DeepsetPeer {
    static final String HOST = "deepset-fixture.invalid";
    static final String TOKEN = "synthetic-deepset-token+/=";
    static final String PASSWORD = "test-only-deepset-keystore-password";
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Path directory;
    private final Map<String, AtomicInteger> indices = new ConcurrentHashMap<>();

    private DeepsetPeer(Path directory) {
        this.directory = directory;
    }

    /**
     * Starts a container-local HTTPS peer and stops when its owner writes a shutdown marker.
     *
     * <p>The test CA is passed explicitly to the source and never changes the machine trust store.
     */
    public static void main(String[] args) throws Exception {
        DeepsetPeer peer = new DeepsetPeer(Path.of(args[0]));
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

    /**
     * Verifies an independent native API request without writing its credentials to a journal.
     *
     * <p>Unexpected paths, methods, token placement or query values fail the active scenario.
     */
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
            if (!matches(exchange, step)) {
                reject(exchange, name, "request contract mismatch at step " + index);
                return;
            }
            append(name, ".requests", index + " " + step.path("path").asText());
            append(name, ".times", Long.toString(System.currentTimeMillis()));
            for (String header : new String[] {"Retry-After"}) {
                if (step.has(header)) {
                    exchange.getResponseHeaders().set(header, step.path(header).asText());
                }
            }
            int delay = step.path("delay").asInt();
            if (delay > 0) {
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            int status = step.path("status").asInt(200);
            String mode = step.path("mode").asText("json");
            if (mode.equals("redirect")) {
                exchange.getResponseHeaders()
                        .set("Location", "https://deepset-trap.invalid/private");
                exchange.sendResponseHeaders(status, -1);
                return;
            }
            if (mode.equals("late-apply")) {
                append(name, ".applied", step.path("upload").toString());
            }
            String contents = step.path("response").asText();
            byte[] body =
                    step.has("bytes")
                            ? Base64.getDecoder().decode(step.path("bytes").asText())
                            : contents.getBytes(StandardCharsets.UTF_8);
            if (mode.equals("truncated")) {
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length + 100L);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(body, 0, body.length / 2);
                    output.flush();
                } catch (IOException deliberatelyIncomplete) {
                    // The exchange closes with fewer bytes than advertised.
                }
                return;
            }
            if (mode.equals("partial") || mode.equals("trickle")) {
                stream(exchange, name, status, body, mode.equals("partial"));
                return;
            }
            if (mode.equals("gzip")) {
                ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                try (GZIPOutputStream gzip = new GZIPOutputStream(buffer)) {
                    gzip.write(body);
                }
                body = buffer.toByteArray();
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
            exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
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

    private static boolean matches(HttpExchange exchange, JsonNode step) throws IOException {
        String method = step.path("method").asText("GET");
        if (!method.equals(exchange.getRequestMethod())
                || !HOST.equals(exchange.getRequestHeaders().getFirst("Host"))
                || !("Bearer " + TOKEN)
                        .equals(exchange.getRequestHeaders().getFirst("Authorization"))
                || exchange.getRequestHeaders().containsKey("Cookie")
                || !"application/json".equals(exchange.getRequestHeaders().getFirst("Accept"))
                || !step.path("path").asText().equals(exchange.getRequestURI().getRawPath())
                || !query(step.path("query").asText())
                        .equals(query(exchange.getRequestURI().getRawQuery()))) {
            return false;
        }
        if ("GET".equals(method)) {
            return exchange.getRequestBody().readNBytes(1).length == 0;
        }
        JsonNode upload = multipart(exchange);
        return step.path("upload").equals(upload);
    }

    private void stream(
            HttpExchange exchange, String name, int status, byte[] body, boolean partial)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, 0);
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

    private static JsonNode multipart(HttpExchange exchange) throws IOException {
        String mime = exchange.getRequestHeaders().getFirst("Content-Type");
        String prefix = "multipart/form-data; boundary=";
        if (mime == null || !mime.startsWith(prefix)) {
            throw new IllegalArgumentException("expected multipart");
        }
        String boundary = "--" + mime.substring(prefix.length());
        byte[] bytes = exchange.getRequestBody().readNBytes(1048577);
        if (bytes.length > 1048576) {
            throw new IllegalArgumentException("fixture upload too large");
        }
        String body = new String(bytes, StandardCharsets.UTF_8);
        String[] parts = body.split(Pattern.quote(boundary), -1);
        if (parts.length != 4 || !parts[0].isEmpty() || !parts[3].equals("--\r\n")) {
            throw new IllegalArgumentException("invalid multipart framing");
        }
        ObjectNode result = JSON.createObjectNode();
        for (int i = 1; i <= 2; i++) {
            String part = parts[i];
            int separator = part.indexOf("\r\n\r\n");
            if (!part.startsWith("\r\n") || separator < 0 || !part.endsWith("\r\n")) {
                throw new IllegalArgumentException("invalid multipart framing");
            }
            String header = part.substring(2, separator);
            String value = part.substring(separator + 4, part.length() - 2);
            String file = "Content-Disposition: form-data; name=\"file\"; filename=\"";
            if (header.startsWith("Content-Disposition: form-data; name=\"meta\"")) {
                result.set("meta", JSON.readTree(value));
            } else if (header.startsWith(file)
                    && header.contains("\r\nContent-Type: text/markdown; charset=utf-8")) {
                result.put(
                        "name",
                        header.substring(file.length(), header.indexOf('"', file.length())));
                result.put("content", value);
            }
        }
        return result;
    }

    private static Map<String, List<String>> query(String query) {
        Map<String, List<String>> values = new HashMap<>();
        if (query == null || query.isEmpty()) {
            return values;
        }
        for (String pair : query.split("&")) {
            String[] parts = pair.split("=", 2);
            String key = URLDecoder.decode(parts[0], StandardCharsets.UTF_8);
            values.computeIfAbsent(key, ignored -> new ArrayList<>())
                    .add(
                            URLDecoder.decode(
                                    parts.length == 2 ? parts[1] : "", StandardCharsets.UTF_8));
        }
        return values;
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
