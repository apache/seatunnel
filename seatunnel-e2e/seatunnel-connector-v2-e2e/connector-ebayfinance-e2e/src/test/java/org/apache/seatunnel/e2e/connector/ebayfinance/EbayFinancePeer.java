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
package org.apache.seatunnel.e2e.connector.ebayfinance;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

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
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.Deflater;
import java.util.zip.GZIPOutputStream;

/**
 * Serves independent native seller-finance requests over distinct OAuth and data HTTPS origins.
 *
 * <p>Both provider hostname aliases resolve to this loopback peer only in the owned engine
 * container. Literal path/query expectations come from provider contracts, not connector resource
 * classes.
 */
public final class EbayFinancePeer {
    static final String HOST = "apiz.ebay.com";
    static final String TOKEN_HOST = "api.ebay.com";
    static final String SANDBOX_TOKEN_HOST = "api.sandbox.ebay.com";
    static final String REFRESH_TOKEN = "synthetic-refresh+/=^#";
    static final String SIGNING_JWE = "eyJhbGciOiJSU0EyNTYifQ.synthetic.iv.cipher.tag";
    static final String SANDBOX_HOST = "apiz.sandbox.ebay.com";
    static final String ACCESS_KEY = "synthetic-ebayfinance-access";
    static final String SECRET = "synthetic-ebayfinance-secret+/=";
    static final String TOKEN = "v^1.1#synthetic-ebay-user-token-one";
    static final String SECOND_TOKEN = "v^1.1#synthetic-ebay-user-token-two";
    static final String PASSWORD = "test-only-ebayfinance-keystore-password";
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Path directory;
    private final Map<String, AtomicInteger> indices = new ConcurrentHashMap<>();

    private EbayFinancePeer(Path directory) {
        this.directory = directory;
    }

    /**
     * Starts a container-local HTTPS peer and stops when its owner writes a shutdown marker.
     *
     * <p>The test CA is passed explicitly to the source and never changes the machine trust store.
     */
    public static void main(String[] args) throws Exception {
        EbayFinancePeer peer = new EbayFinancePeer(Path.of(args[0]));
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

    private boolean validSignature(HttpExchange exchange, JsonNode step) {
        if (!step.path("signing").asBoolean(false)) {
            return !exchange.getRequestHeaders().containsKey("Signature")
                    && !exchange.getRequestHeaders().containsKey("Signature-Input")
                    && !exchange.getRequestHeaders().containsKey("x-ebay-signature-key");
        }
        try {
            String input = exchange.getRequestHeaders().getFirst("Signature-Input");
            String encoded = exchange.getRequestHeaders().getFirst("Signature");
            String key = exchange.getRequestHeaders().getFirst("x-ebay-signature-key");
            String prefix =
                    "sig1=(\"x-ebay-signature-key\" \"@method\" \"@path\" \"@authority\");created=";
            if (input == null
                    || !input.startsWith(prefix)
                    || !SIGNING_JWE.equals(key)
                    || encoded == null
                    || !encoded.startsWith("sig1=:")
                    || !encoded.endsWith(":")) return false;
            long created = Long.parseLong(input.substring(prefix.length()));
            if (Math.abs(Instant.now().getEpochSecond() - created) > 60) return false;
            String base =
                    "\"x-ebay-signature-key\": "
                            + SIGNING_JWE
                            + "\n\"@method\": GET\n\"@path\": "
                            + exchange.getRequestURI().getRawPath()
                            + "\n\"@authority\": "
                            + exchange.getRequestHeaders().getFirst("Host")
                            + "\n\"@signature-params\": "
                            + input.substring(5);
            Signature verifier = Signature.getInstance("SHA256withRSA");
            verifier.initVerify(
                    KeyFactory.getInstance("RSA")
                            .generatePublic(
                                    new X509EncodedKeySpec(
                                            Files.readAllBytes(
                                                    directory.resolve("signing-public.der")))));
            verifier.update(base.getBytes(StandardCharsets.US_ASCII));
            return verifier.verify(
                    Base64.getDecoder().decode(encoded.substring(6, encoded.length() - 1)));
        } catch (GeneralSecurityException | IOException | IllegalArgumentException invalid) {
            return false;
        }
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
            byte[] input = exchange.getRequestBody().readNBytes(4 * 1024 * 1024 + 1);
            boolean grant = step.path("grant").asBoolean(false);
            boolean capture = step.path("capture_body").asBoolean(false);
            JsonNode captured =
                    !grant && input.length > 0 && input.length <= 4 * 1024 * 1024
                            ? JSON.readTree(input)
                            : null;
            boolean bodyMatches =
                    grant
                            ? Arrays.equals(
                                    input,
                                    "grant_type=refresh_token&refresh_token=synthetic-refresh%2B%2F%3D%5E%23"
                                            .getBytes(StandardCharsets.US_ASCII))
                            : step.has("body")
                                    ? step.get("body").equals(captured)
                                    : capture ? captured != null : input.length == 0;
            Map<String, String> expectedQuery = new HashMap<>();
            if (step.has("query")) {
                step.path("query")
                        .fields()
                        .forEachRemaining(
                                entry ->
                                        expectedQuery.put(
                                                entry.getKey(), entry.getValue().asText()));
            }
            String expectedAuth =
                    grant
                            ? "Basic "
                                    + Base64.getEncoder()
                                            .encodeToString(
                                                    (ACCESS_KEY
                                                                    + ":"
                                                                    + step.path("secret")
                                                                            .asText(SECRET))
                                                            .getBytes(StandardCharsets.UTF_8))
                            : "Bearer " + step.path("bearer").asText(TOKEN);
            String expectedAccept = "application/json";
            String contentType = exchange.getRequestHeaders().getFirst("Content-Type");
            if (!step.path("method").asText("GET").equals(exchange.getRequestMethod())
                    || !bodyMatches
                    || !validSignature(exchange, step)
                    || !Objects.equals(
                            grant ? null : step.path("marketplace").asText("EBAY_US"),
                            exchange.getRequestHeaders().getFirst("X-EBAY-C-MARKETPLACE-ID"))
                    || !step.path("host")
                            .asText(grant ? TOKEN_HOST : HOST)
                            .equals(exchange.getRequestHeaders().getFirst("Host"))
                    || !expectedAuth.equals(exchange.getRequestHeaders().getFirst("Authorization"))
                    || exchange.getRequestHeaders().containsKey("X-Auth-Token")
                    || !Objects.equals(
                            step.has("correlation") ? step.path("correlation").asText() : null,
                            exchange.getRequestHeaders().getFirst("X-Correlation-Id"))
                    || exchange.getRequestHeaders().containsKey("Cookie")
                    || exchange.getRequestHeaders().containsKey("x-api-key")
                    || exchange.getRequestHeaders().containsKey("api_key")
                    || !expectedAccept.equals(exchange.getRequestHeaders().getFirst("Accept"))
                    || grant
                            && (contentType == null
                                    || !contentType
                                            .split(";", 2)[0]
                                            .trim()
                                            .equals("application/x-www-form-urlencoded"))
                    || !step.path("path").asText().equals(exchange.getRequestURI().getRawPath())
                    || !expectedQuery.equals(query(exchange.getRequestURI().getRawQuery()))) {
                reject(exchange, name, "request contract mismatch at step " + index);
                return;
            }
            if (capture) {
                append(name, ".bodies", JSON.writeValueAsString(captured));
            }
            append(name, ".requests", index + " " + step.path("path").asText());
            append(name, ".times", Long.toString(System.currentTimeMillis()));
            if (step.path("mode").asText().equals("disconnect")) {
                exchange.close();
                return;
            }
            for (String header : new String[] {"Retry-After", "Link", "X-Rate-Limit-Reset"}) {
                if (step.has(header)) {
                    if (step.path(header).isArray()) {
                        for (JsonNode value : step.path(header))
                            exchange.getResponseHeaders().add(header, value.asText());
                    } else exchange.getResponseHeaders().set(header, step.path(header).asText());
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
                exchange.getResponseHeaders()
                        .set("Location", "https://ebayfinance-trap.invalid/private");
                exchange.sendResponseHeaders(status, -1);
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

    /**
     * Emits legal gzip whose wire payload exceeds its decoded length.
     *
     * <p>This distinguishes the wire guard from the independent decoded byte guard.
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

    private static Map<String, String> query(String query) {
        Map<String, String> values = new HashMap<>();
        if (query == null || query.isEmpty()) {
            return values;
        }
        for (String pair : query.split("&")) {
            String[] parts = pair.split("=", 2);
            String key = URLDecoder.decode(parts[0], StandardCharsets.UTF_8);
            if (values.put(
                            key,
                            URLDecoder.decode(
                                    parts.length == 2 ? parts[1] : "", StandardCharsets.UTF_8))
                    != null) {
                throw new IllegalArgumentException("duplicate query parameter");
            }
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
