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
package org.apache.seatunnel.e2e.connector.cjaffiliate;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyStore;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPOutputStream;

/**
 * Serves an independent sequence of read-only CJ Affiliate contract responses over real TLS.
 *
 * <p>The production hostname resolves to this loopback peer only in the owned engine container. The
 * request parser independently checks the native GraphQL contract and all selected fields.
 */
public final class CjAffiliatePeer {
    static final String HOST = "commissions.api.cj.com";
    static final String TOKEN = "synthetic-cj-fixture:+&=/%?";
    static final String PASSWORD = "test-only-cj-affiliate-keystore-password";
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Path directory;
    private final Map<String, AtomicInteger> indices = new ConcurrentHashMap<>();

    private CjAffiliatePeer(Path directory) {
        this.directory = directory;
    }

    /**
     * Starts a container-local HTTPS peer and stops when its owner writes a shutdown marker.
     *
     * <p>The test CA is passed explicitly to the source and never changes the machine trust store.
     */
    public static void main(String[] args) throws Exception {
        CjAffiliatePeer peer = new CjAffiliatePeer(Path.of(args[0]));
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
            byte[] request = exchange.getRequestBody().readNBytes(16385);
            if (!"POST".equals(exchange.getRequestMethod())
                    || request.length > 16384
                    || !HOST.equals(exchange.getRequestHeaders().getFirst("Host"))
                    || !("Bearer " + TOKEN)
                            .equals(exchange.getRequestHeaders().getFirst("Authorization"))
                    || exchange.getRequestHeaders().get("Authorization").size() != 1
                    || !"application/x-www-form-urlencoded"
                            .equals(exchange.getRequestHeaders().getFirst("Content-Type"))
                    || !Integer.toString(request.length)
                            .equals(exchange.getRequestHeaders().getFirst("Content-Length"))
                    || exchange.getRequestHeaders().containsKey("x-api-key")
                    || exchange.getRequestHeaders().containsKey("Cookie")
                    || !"application/json".equals(exchange.getRequestHeaders().getFirst("Accept"))
                    || !"/query".equals(exchange.getRequestURI().getRawPath())
                    || exchange.getRequestURI().getRawQuery() != null
                    || !matchesQuery(step, new String(request, StandardCharsets.UTF_8))) {
                reject(exchange, name, "request contract mismatch at step " + index);
                return;
            }
            append(name, ".requests", index + " /query");
            append(name, ".times", Long.toString(System.currentTimeMillis()));
            if (step.has("Retry-After")) {
                exchange.getResponseHeaders().set("Retry-After", step.path("Retry-After").asText());
            }
            int status = step.path("status").asInt(200);
            String mode = step.path("mode").asText("json");
            if (mode.equals("redirect")) {
                exchange.getResponseHeaders()
                        .set("Location", "https://cj-affiliate-trap.invalid/private");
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
        } catch (IllegalArgumentException | JsonProcessingException invalid) {
            reject(exchange, name, "invalid request encoding");
        } finally {
            exchange.close();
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

    // This oracle follows the advertiser API field table, independently of the source query
    // builder.
    private static final Set<String> COMMISSION_FIELDS =
            Set.of(
                    "actionStatus",
                    "actionTrackerId",
                    "actionTrackerName",
                    "actionType",
                    "adOwner",
                    "advCommissionAmountAdvCurrency",
                    "advCommissionAmountUsd",
                    "advertiserId",
                    "advertiserName",
                    "aid",
                    "cjFeeAdvCurrency",
                    "cjFeeUsd",
                    "clickDate",
                    "clickReferringURL",
                    "commissionId",
                    "concludingBrowser",
                    "concludingDeviceName",
                    "concludingDeviceType",
                    "correctionReason",
                    "country",
                    "coupon",
                    "eventDate",
                    "initiatingBrowser",
                    "initiatingDeviceName",
                    "initiatingDeviceType",
                    "isCrossDevice",
                    "lockingDate",
                    "lockingMethod",
                    "newToFile",
                    "orderDiscountAdvCurrency",
                    "orderDiscountOrigCurrency",
                    "orderDiscountPubCurrency",
                    "orderDiscountUsd",
                    "orderId",
                    "original",
                    "originalActionId",
                    "postingDate",
                    "pubCommissionAmountPubCurrency",
                    "pubCommissionAmountUsd",
                    "publisherId",
                    "publisherName",
                    "reviewedStatus",
                    "saleAmountAdvCurrency",
                    "saleAmountPubCurrency",
                    "saleAmountUsd",
                    "siteToStoreOffer",
                    "source",
                    "websiteId",
                    "websiteName");
    private static final Set<String> PAGE_FIELDS =
            Set.of("count", "limit", "payloadComplete", "maxCommissionId");
    private static final String LITERAL = "(\"(?:[^\"\\\\]|\\\\.)*\")";
    private static final Pattern QUERY =
            Pattern.compile(
                    "\\s*query\\s*\\{\\s*advertiserCommissions\\s*\\(\\s*forAdvertisers\\s*:\\s*\\[\\s*"
                            + LITERAL
                            + "\\s*\\]\\s*,\\s*sincePostingDate\\s*:\\s*"
                            + LITERAL
                            + "\\s*,\\s*beforePostingDate\\s*:\\s*"
                            + LITERAL
                            + "(?:\\s*,\\s*sinceCommissionId\\s*:\\s*"
                            + LITERAL
                            + ")?"
                            + "\\s*\\)\\s*\\{\\s*([A-Za-z\\s]+)\\s+records\\s*\\{\\s*"
                            + "([A-Za-z\\s]+)\\s*\\}\\s*\\}\\s*\\}\\s*");

    private static boolean matchesQuery(JsonNode step, String raw) throws IOException {
        Matcher match = QUERY.matcher(raw);
        if (!match.matches()) {
            return false;
        }
        return step.path("cid").equals(JSON.readTree(match.group(1)))
                && step.path("since").equals(JSON.readTree(match.group(2)))
                && step.path("before").equals(JSON.readTree(match.group(3)))
                && (match.group(4) == null
                        ? !step.has("cursor")
                        : step.path("cursor").equals(JSON.readTree(match.group(4))))
                && fieldsMatch(match.group(5), PAGE_FIELDS)
                && fieldsMatch(match.group(6), COMMISSION_FIELDS);
    }

    private static boolean fieldsMatch(String value, Set<String> expected) {
        List<String> actual = List.of(value.trim().split("\\s+"));
        return actual.size() == expected.size()
                && expected.containsAll(actual)
                && actual.containsAll(expected);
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
