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
package org.apache.seatunnel.e2e.connector.ebayfulfillment;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.ebayfulfillment.EbayFulfillmentRecoveryProbe;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies native seller-order OAuth, modification filters and offset reads through the Java 11
 * Zeta engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, native offset traversal and half-open
 * modification windows and fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EbayFulfillmentIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static String trust, wrongTrust, wrongNameTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust =
                identity(
                        "trusted",
                        EbayFulfillmentPeer.HOST + ",dns:" + EbayFulfillmentPeer.SANDBOX_HOST);
        wrongTrust =
                identity(
                        "untrusted",
                        EbayFulfillmentPeer.HOST + ",dns:" + EbayFulfillmentPeer.SANDBOX_HOST);
        wrongNameTrust = identity("wrong-name", "unrelated.invalid");
        engine = new Engine(directory);
        engine.startUp();
        peer = tasks.submit(engine::peer);
        Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> engine.exists("ready"));
    }

    @AfterEach
    void rejectsUnexpectedTrafficAndRestoresTheNormalCertificate() throws Exception {
        if (active != null) {
            assertFalse(engine.exists(active + ".invalid"), active);
        }
        selectIdentity("trusted");
    }

    @AfterAll
    void stopsOnlyOwnedServices() throws Exception {
        try {
            if (engine != null) {
                try {
                    if (peer != null) {
                        engine.touch("stop");
                        success(peer.get(20, TimeUnit.SECONDS));
                    }
                } finally {
                    engine.tearDown();
                }
            }
        } finally {
            tasks.shutdownNow();
        }
    }

    private static final String FIRST = "2024-02-29T00:00:00Z", LAST = "2024-03-01T00:00:00Z";
    private static final String EXTRA =
            ",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"";

    @Test
    void readsCompleteOrdersByModificationRatherThanCreationDate() throws Exception {
        Settings s = new Settings("modified-orders");
        String row =
                order(
                        "01-10000-11111",
                        FIRST,
                        EXTRA
                                + ",\"creationDate\":\"2024-01-01T00:00:00Z\",\"buyer\":{\"username\":\"fixture-buyer\",\"buyerRegistrationAddress\":{\"contactAddress\":{\"countryCode\":\"US\"},\"email\":null}},\"lineItems\":[{\"lineItemId\":\"123\",\"quantity\":2,\"total\":{\"value\":\"10.23\",\"currency\":\"USD\"}}],\"cancelStatus\":{\"cancelRequests\":[]}");
        ObjectNode step = page(0, null, 200, row);
        assertEquals(
                "lastmodifieddate:[2024-02-29T00:00:00.000Z..2024-03-01T00:00:00.000Z]",
                step.path("query").path("filter").asText());
        program(s.name, List.of(grant(EbayFulfillmentPeer.TOKEN, 7200), step));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected(row)));
    }

    @Test
    void scopesBothSandboxOAuthAndOrderRequestsToTheSandboxOrigin() throws Exception {
        Settings s = new Settings("sandbox");
        s.environment = "sandbox";
        String row = order("sandbox", FIRST, EXTRA);
        program(
                s.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200)
                                .put("host", EbayFulfillmentPeer.SANDBOX_HOST),
                        page(0, null, 200, row).put("host", EbayFulfillmentPeer.SANDBOX_HOST)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected(row)));
    }

    @Test
    void appliesHalfOpenModificationBoundsWithoutLosingFinerFractionalValues() throws Exception {
        Settings s = new Settings("half-open");
        String before = order("before", "2024-02-28T23:59:59.999999999Z", ""),
                lower = order("lower", "2024-02-29T01:00:00+01:00", EXTRA),
                fine = order("fine", "2024-02-29T23:59:59.999999999Z", EXTRA),
                upper = order("upper", LAST, "");
        program(
                s.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200),
                        page(0, null, 200, before, lower, fine, upper)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected(lower), expected(fine)));
    }

    @Test
    void followsNativeOffsetLinksAcrossShortAndEmptyPagesAndAcceptsExplicitZero() throws Exception {
        Settings s = new Settings("native-next");
        String a = order("a", FIRST, EXTRA), b = order("b", FIRST, EXTRA);
        program(
                s.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200),
                        page(0, 200, 200, a),
                        page(200, 400, 200),
                        page(400, null, 200, b)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(s.name, List.of(expected(a), expected(b)));
        Settings zero = new Settings("explicit-zero");
        program(
                zero.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200),
                        page(0, null, 200).put("response", "{\"total\":0}")));
        success(run(zero));
        consumed(zero.name, 2);
        assertRows(zero.name, List.of());
        Settings unsupported = new Settings("undocumented-204");
        unsupported.retries = 3;
        bad(
                unsupported,
                List.of(page(0, null, 200).put("status", 204).put("response", "")),
                "HTTP 204");
    }

    @Test
    void enforcesTheNativeTwoHundredPageBoundAndFiniteLogicalPageBudget() throws Exception {
        Settings s = new Settings("page-max");
        List<String> records = new ArrayList<>();
        List<JsonNode> expected = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            String row = order("order-" + i, FIRST, "");
            records.add(row);
            expected.add(expected(row));
        }
        program(
                s.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200),
                        page(0, null, 200, records.toArray(new String[0]))));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, expected);
        Settings tooLarge = new Settings("page-201");
        tooLarge.page = 201;
        fails(tooLarge, List.of(), "page_size");
        Settings overflow = new Settings("returned-page-over");
        overflow.page = 1;
        bad(
                overflow,
                List.of(page(0, null, 1, order("a", FIRST, ""), order("b", FIRST, ""))),
                "page size");
        Settings capped = new Settings("page-budget");
        capped.pages = 1;
        bad(capped, List.of(page(0, 200, 200)), "max_pages");
    }

    @Test
    void rejectsChangedOriginEndpointFilterLimitAndInvalidPaginationBeforeOutput()
            throws Exception {
        String path = "/sell/fulfillment/v1/order",
                encoded = URLEncoder.encode(filter(FIRST, LAST), StandardCharsets.UTF_8);
        String[] links = {
            "https://trap.invalid" + path + "?offset=200",
            "http://" + EbayFulfillmentPeer.HOST + path + "?offset=200",
            "https://user@" + EbayFulfillmentPeer.HOST + path + "?offset=200",
            "https://" + EbayFulfillmentPeer.HOST + "/identity/v1/oauth2/token?offset=200",
            "?filter=creationdate:changed&limit=200&offset=200",
            "?filter=" + encoded + "&limit=1&offset=200",
            "?filter=" + encoded + "&limit=200&offset=0",
            "?filter=" + encoded + "&limit=200&offset=200&offset=400"
        };
        for (int i = 0; i < links.length; i++) {
            ObjectNode root =
                    (ObjectNode)
                            JSON.readTree(
                                    page(0, 200, 200, order("valid", FIRST, EXTRA))
                                            .path("response")
                                            .asText());
            root.put("next", links[i]);
            bad(
                    new Settings("next-invalid-" + i),
                    List.of(page(0, null, 200).put("response", root.toString())),
                    "EbayFulfillment");
        }
        for (String key : List.of("offset", "limit", "total")) {
            ObjectNode root =
                    (ObjectNode)
                            JSON.readTree(
                                    page(0, null, 200, order("valid", FIRST, EXTRA))
                                            .path("response")
                                            .asText());
            root.put(key, key.equals("total") ? 2 : 7);
            bad(
                    new Settings("invalid-metadata-" + key),
                    List.of(page(0, null, 200).put("response", root.toString())),
                    "EbayFulfillment");
        }
    }

    @Test
    void validatesAllOrderIdentifiersDatesAndEnvelopesBeforePublishingAnyPrefix() throws Exception {
        for (String raw :
                List.of(
                        "{\"orderId\":\"missing-time\",\"creationDate\":\"" + FIRST + "\"}",
                        "{\"orderId\":1,\"lastModifiedDate\":\"" + FIRST + "\"}",
                        "{\"orderId\":null,\"lastModifiedDate\":\"" + FIRST + "\"}",
                        "{\"orderId\":\"\",\"lastModifiedDate\":\"" + FIRST + "\"}",
                        "{\"orderId\":\"null-date\",\"lastModifiedDate\":null}",
                        order("x".repeat(2049), FIRST, ""),
                        "{\"orderId\":\"bad-date\",\"lastModifiedDate\":\"2024-02-30T00:00:00Z\"}",
                        "{\"lastModifiedDate\":\"" + FIRST + "\"}")) {
            bad(
                    new Settings("bad-record-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page(0, null, 200, order("valid", FIRST, EXTRA), raw)),
                    "EbayFulfillment");
        }
        for (String raw :
                List.of(
                        "{}",
                        "{\"orders\":{}}",
                        "{\"orders\":[],\"total\":-1}",
                        "{\"errors\":[{\"message\":\"private-provider-message\"}]}")) {
            bad(
                    new Settings("bad-envelope-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page(0, null, 200).put("response", raw)),
                    "EbayFulfillment");
        }
        Settings warnings = new Settings("native-warnings");
        String row = order("warning", FIRST, EXTRA);
        ObjectNode value =
                (ObjectNode) JSON.readTree(page(0, null, 200, row).path("response").asText());
        value.putArray("warnings").addObject().put("errorId", 32101);
        program(
                warnings.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200),
                        page(0, null, 200).put("response", value.toString())));
        success(run(warnings));
        consumed(warnings.name, 2);
        assertRows(warnings.name, List.of(expected(row)));
    }

    @Test
    void rejectsInvalidConfigurationAndCompletesEqualModificationBoundsWithoutNetwork()
            throws Exception {
        for (String key :
                List.of(
                        "page_size",
                        "max_pages",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms",
                        "max_retry_delay_ms")) {
            Settings s = new Settings("invalid-option-" + key);
            s.override = key;
            s.overrideValue = 0;
            fails(s, List.of(), key);
        }
        for (String start : List.of("2024-02-30T00:00:00Z", "2024-02-29T00:00:00.000000001Z")) {
            Settings s = new Settings("invalid-start-" + start.length());
            s.start = start;
            fails(s, List.of(), "start_date");
        }
        Settings noStart = new Settings("missing-start");
        noStart.start = null;
        fails(noStart, List.of(), "start_date");
        Settings environment = new Settings("invalid-environment");
        environment.environment = "untrusted";
        fails(environment, List.of(), "environment");
        Settings empty = new Settings("empty-window");
        empty.end = FIRST;
        program(empty.name, List.of());
        success(run(empty));
        consumed(empty.name, 0);
        assertRows(empty.name, List.of());
    }

    @Test
    void verifiesSerializedPartialOrderReplayFrozenBoundsAndZeroWorkScopeFailures()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "filtered-change",
                        "frozen")) {
            List<String> first = new ArrayList<>();
            for (int i = 1; i <= 33; i++)
                first.add(order("order-" + i, FIRST, ",\"marker\":\"synthetic-response-record\""));
            if (mode.equals("filtered-change") || mode.equals("frozen"))
                first.add(order("outside", "2100-01-01T00:00:00Z", ",\"marker\":\"outside\""));
            List<String> replay = new ArrayList<>(first);
            if (mode.equals("changed-prefix"))
                replay.set(0, replay.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                replay.set(32, replay.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("filtered-change"))
                replay.set(33, replay.get(33).replace("outside", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 1; i <= 33; i++)
                    replay.set(
                            i - 1,
                            "{\"marker\":\"synthetic-response-record\",\"lastModifiedDate\":\""
                                    + FIRST
                                    + "\",\"orderId\":\"order-"
                                    + i
                                    + "\"}");
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    grant(EbayFulfillmentPeer.TOKEN, 7200),
                                    page(0, 50, 50, first.toArray(new String[0])),
                                    grant(EbayFulfillmentPeer.TOKEN, 7200),
                                    page(0, 50, 50, replay.toArray(new String[0]))));
            boolean rejected = mode.startsWith("changed-") || mode.equals("filtered-change");
            if (!rejected) steps.add(page(50, null, 50));
            program("probe-" + mode, steps);
            success(engine.probe(mode));
            consumed("probe-" + mode, rejected ? 4 : 5);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String order(String id, String modified, String extra) {
        return "{\"orderId\":"
                + JSON.getNodeFactory().textNode(id)
                + ",\"lastModifiedDate\":"
                + JSON.getNodeFactory().textNode(modified)
                + extra
                + "}";
    }

    private static JsonNode expected(String raw) throws IOException {
        JsonNode value = JSON.readTree(raw);
        ObjectNode out =
                JSON.createObjectNode()
                        .put("order_id", value.path("orderId").textValue())
                        .put(
                                "last_modified_at",
                                OffsetDateTime.parse(value.path("lastModifiedDate").textValue())
                                        .toInstant()
                                        .toString());
        out.set("record", value);
        return out;
    }

    private static ObjectNode grant(String token, int seconds) {
        return JSON.createObjectNode()
                .put("host", EbayFulfillmentPeer.HOST)
                .put("path", "/identity/v1/oauth2/token")
                .put("method", "POST")
                .put("grant", true)
                .put(
                        "response",
                        "{\"access_token\":"
                                + JSON.getNodeFactory().textNode(token)
                                + ",\"token_type\":\"User Access Token\",\"expires_in\":"
                                + seconds
                                + "}");
    }

    private static String filter(String start, String end) {
        DateTimeFormatter f =
                DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'", Locale.ROOT)
                        .withZone(ZoneOffset.UTC);
        return "lastmodifieddate:["
                + f.format(Instant.parse(start))
                + ".."
                + f.format(Instant.parse(end))
                + "]";
    }

    private static ObjectNode page(int offset, Integer next, int limit, String... rows) {
        String path = "/sell/fulfillment/v1/order", filter = filter(FIRST, LAST);
        ObjectNode root = JSON.createObjectNode().put("offset", offset).put("limit", limit);
        ArrayNode values = root.putArray("orders");
        for (String row : rows) {
            try {
                values.add(JSON.readTree(row));
            } catch (IOException invalid) {
                throw new IllegalArgumentException("invalid independent order fixture", invalid);
            }
        }
        if (next != null)
            root.put(
                    "next",
                    "https://"
                            + EbayFulfillmentPeer.HOST
                            + path
                            + "?filter="
                            + URLEncoder.encode(filter, StandardCharsets.UTF_8)
                            + "&limit="
                            + limit
                            + "&offset="
                            + next);
        ObjectNode step =
                JSON.createObjectNode()
                        .put("host", EbayFulfillmentPeer.HOST)
                        .put("path", path)
                        .put("response", root.toString());
        step.putObject("query")
                .put("filter", filter)
                .put("limit", Integer.toString(limit))
                .put("offset", Integer.toString(offset));
        return step;
    }

    private void bad(Settings s, List<ObjectNode> data, String reason) throws Exception {
        List<ObjectNode> steps = new ArrayList<>();
        steps.add(grant(EbayFulfillmentPeer.TOKEN, 7200));
        steps.addAll(data);
        fails(s, steps, reason);
    }

    @Test
    void renewsNativeOpaqueUserTokensByExpiryOrExactlyOneUnauthorizedRead() throws Exception {
        String row = order("renewed", FIRST, EXTRA);
        Settings unauthorized = new Settings("renew-401");
        program(
                unauthorized.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200),
                        page(0, null, 200).put("status", 401),
                        grant(EbayFulfillmentPeer.SECOND_TOKEN, 7200),
                        page(0, null, 200, row).put("bearer", EbayFulfillmentPeer.SECOND_TOKEN)));
        success(run(unauthorized));
        consumed(unauthorized.name, 4);
        assertRows(unauthorized.name, List.of(expected(row)));
        Settings expiry = new Settings("renew-expiry");
        program(
                expiry.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 5),
                        page(0, 200, 200).put("delay_ms", 6000),
                        grant(EbayFulfillmentPeer.SECOND_TOKEN, 7200),
                        page(200, null, 200, row).put("bearer", EbayFulfillmentPeer.SECOND_TOKEN)));
        success(run(expiry));
        consumed(expiry.name, 4);
        Settings twice = new Settings("renew-once");
        twice.retries = 3;
        fails(
                twice,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200),
                        page(0, null, 200).put("status", 401),
                        grant(EbayFulfillmentPeer.SECOND_TOKEN, 7200),
                        page(0, null, 200)
                                .put("bearer", EbayFulfillmentPeer.SECOND_TOKEN)
                                .put("status", 401)),
                "401 after renewing");
    }

    @Test
    void neverBlindlyReplaysRefreshPostsAndRejectsInvalidOrAlreadyExpiredTokens() throws Exception {
        for (int status : List.of(400, 401, 403, 408, 500, 502, 503, 504)) {
            Settings s = new Settings("token-status-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            grant(EbayFulfillmentPeer.TOKEN, 7200)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "token HTTP " + status);
        }
        Settings disconnected = new Settings("token-disconnect");
        disconnected.retries = 3;
        fails(
                disconnected,
                List.of(grant(EbayFulfillmentPeer.TOKEN, 7200).put("mode", "disconnect")),
                "token request did not complete");
        Settings quota = new Settings("token-quota");
        quota.retries = 1;
        program(
                quota.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200)
                                .put("status", 429)
                                .put("Retry-After", "1"),
                        grant(EbayFulfillmentPeer.TOKEN, 7200),
                        page(0, null, 200)));
        success(run(quota));
        consumed(quota.name, 3);
        delayAtLeast(quota.name, 1000);
        for (String body :
                List.of(
                        "{}",
                        "{\"access_token\":\"bad token\",\"token_type\":\"User Access Token\",\"expires_in\":7200}",
                        "{\"access_token\":\"opaque^#\",\"token_type\":\"User Access Token\",\"expires_in\":0}",
                        "{\"access_token\":\"opaque^#\",\"token_type\":\"User Access Token\",\"expires_in\":1.5}"))
            fails(
                    new Settings("invalid-token-" + Integer.toUnsignedString(body.hashCode())),
                    List.of(grant(EbayFulfillmentPeer.TOKEN, 7200).put("response", body)),
                    "seller token");
        fails(
                new Settings("expired-acquisition"),
                List.of(grant(EbayFulfillmentPeer.TOKEN, 1).put("delay_ms", 1500)),
                "expired during acquisition");
    }

    @Test
    void retriesFiniteDataFailuresAndStopsPermanentResponsesWithoutPayloadLeaks() throws Exception {
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("read-retry-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            grant(EbayFulfillmentPeer.TOKEN, 7200),
                            page(0, null, 200).put("status", status).put("Retry-After", "1"),
                            page(0, null, 200)));
            success(run(s));
            consumed(s.name, 3);
        }
        for (int status : List.of(400, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.retries = 3;
            bad(
                    s,
                    List.of(
                            page(0, null, 200)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        bad(
                new Settings("redirect"),
                List.of(page(0, null, 200).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void retriesDisconnectedReadsWithinTheCachedTokenAndRejectsOversizedRetryAdvice()
            throws Exception {
        Settings disconnected = new Settings("data-disconnected");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200),
                        page(0, null, 200).put("mode", "disconnect"),
                        page(0, null, 200)));
        success(run(disconnected));
        consumed(disconnected.name, 3);
        Settings huge = new Settings("retry-delay-over");
        huge.retries = 3;
        bad(
                huge,
                List.of(page(0, null, 200).put("status", 429).put("Retry-After", "99999")),
                "server retry delay exceeds");
        Settings date = new Settings("retry-http-date");
        date.retries = 1;
        program(
                date.name,
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200),
                        page(0, null, 200).put("status", 503).put("retry_after_date_seconds", 2),
                        page(0, null, 200)));
        success(run(date));
        consumed(date.name, 3);
    }

    @Test
    void enforcesExactWireDecodedJsonMediaAndParsingBoundsWithoutSuccessReplay() throws Exception {
        String empty = page(0, null, 200).path("response").asText();
        int padding = 1024 - empty.getBytes(StandardCharsets.UTF_8).length - 13;
        String exact =
                empty.substring(0, empty.length() - 1)
                        + ",\"padding\":\""
                        + "x".repeat(padding)
                        + "\"}";
        assertEquals(1024, exact.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings bound = new Settings("exact-cap-" + mode);
            bound.bytes = 1024;
            program(
                    bound.name,
                    List.of(
                            grant(EbayFulfillmentPeer.TOKEN, 7200),
                            page(0, null, 200).put("response", exact).put("mode", mode)));
            success(run(bound));
            consumed(bound.name, 2);
            Settings over = new Settings("over-cap-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            bad(
                    over,
                    List.of(
                            page(0, null, 200)
                                    .put(
                                            "response",
                                            exact.substring(0, exact.length() - 2) + "x\"}")
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings wire = new Settings("wire-stored-" + chunked);
            wire.bytes = 1024;
            wire.retries = 3;
            bad(
                    wire,
                    List.of(
                            page(0, null, 200)
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds max_response_bytes");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("corrupt-" + mode);
            s.retries = 3;
            bad(s, List.of(page(0, null, 200).put("mode", mode)), "EbayFulfillment");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            bad(
                    new Settings("media-" + mime.length()),
                    List.of(page(0, null, 200).put("mime", mime)),
                    "EbayFulfillment");
        bad(
                new Settings("invalid-utf8"),
                List.of(
                        page(0, null, 200)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw : List.of("{\"orders\":[],\"orders\":[]}", "{\"orders\":[]} []"))
            bad(
                    new Settings("malformed-json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page(0, null, 200).put("response", raw)),
                    "JSON");
        bad(
                new Settings("json-depth"),
                List.of(
                        page(
                                0,
                                null,
                                200,
                                order(
                                        "nested",
                                        FIRST,
                                        ",\"extra\":" + "[".repeat(95) + "0" + "]".repeat(95)))),
                "JSON");
    }

    @Test
    void maintainsTlsIdentityAndCancelsDuringEitherGrantOrDataBody() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings name = new Settings("wrong-name");
        name.trust = wrongNameTrust;
        fails(name, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        for (boolean authenticating : List.of(false, true)) {
            Settings s = new Settings("cancel-" + authenticating);
            List<ObjectNode> steps = new ArrayList<>();
            if (!authenticating) steps.add(grant(EbayFulfillmentPeer.TOKEN, 7200));
            steps.add(
                    authenticating
                            ? grant(EbayFulfillmentPeer.TOKEN, 7200).put("mode", "trickle")
                            : page(0, null, 200).put("mode", "trickle"));
            program(s.name, steps);
            String id = jobId();
            Future<Container.ExecResult> running =
                    tasks.submit(() -> engine.executeSettings(s, id, false));
            try {
                Awaitility.await()
                        .atMost(30, TimeUnit.SECONDS)
                        .until(() -> engine.exists(s.name + ".started"));
                success(engine.cancelJob(id));
                running.get(30, TimeUnit.SECONDS);
                Awaitility.await()
                        .atMost(10, TimeUnit.SECONDS)
                        .until(() -> engine.exists(s.name + ".disconnected"));
            } finally {
                engine.touch(s.name + ".release");
                if (!running.isDone()) {
                    engine.cancelJob(id);
                    running.cancel(true);
                }
            }
            consumed(s.name, steps.size());
            assertRows(s.name, List.of());
        }
    }

    @Test
    void restoresACommittedOffsetWithFreshGrantAndRotatedApplicationSecret() throws Exception {
        Settings s = new Settings("offset-savepoint");
        String a = order("a", FIRST, EXTRA), b = order("b", FIRST, EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                grant(EbayFulfillmentPeer.TOKEN, 7200),
                                page(0, 200, 200, a),
                                page(200, null, 200, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected(a)));
        s.secret = "synthetic-rotated-secret";
        program(
                "offset-restored",
                List.of(
                        grant(EbayFulfillmentPeer.TOKEN, 7200).put("secret", s.secret),
                        page(200, null, 200, b)));
        success(engine.executeSettings(s, id, true));
        consumed("offset-restored", 2);
        assertRows(s.name, List.of(expected(a), expected(b)));
    }

    @Test
    void restoresATerminalSavepointWithoutAnyAuthenticatedRequestOrDuplicateRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/ebayfulfillment-terminal.conf";
        String row = order("terminal", FIRST, EXTRA);
        program(s.name, List.of(grant(EbayFulfillmentPeer.TOKEN, 3600), page(0, null, 200, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, List.of(expected(row))));
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 2);
        program("terminal-restored", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.executeSettings(s, id, true));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, List.of(expected(row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            long baseline = engine.getCompletedCheckpointCount(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.getCompletedCheckpointCount(id) > baseline);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, steps.size());
        return id;
    }

    private void delayAtLeast(String name, long millis) throws Exception {
        List<String> times = engine.lines(name + ".times");
        assertTrue(
                Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= millis,
                times.toString());
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 3, line);
            assertTrue(parsed.path("record").isTextual(), line);
            ObjectNode row = (ObjectNode) parsed;
            row.set("record", JSON.readTree(parsed.path("record").textValue()));
            actual.merge(row, 1, Integer::sum);
        }
        expected.forEach(row -> wanted.merge(row, 1, Integer::sum));
        assertEquals(wanted, actual, name);
    }

    private void program(String name, List<ObjectNode> steps) throws Exception {
        ArrayNode script = JSON.createArrayNode();
        steps.forEach(script::add);
        Path file = Files.createTempFile(directory, "script-", ".json");
        Files.writeString(file, script.toString());
        engine.install(file, name + ".json");
        Path selected = Files.createTempFile(directory, "active-", ".txt");
        Files.writeString(selected, name);
        engine.install(selected, "active");
        active = name;
    }

    private void selectIdentity(String identity) throws Exception {
        if (identity.equals("trusted") && !engine.exists("identity")) {
            return;
        }
        Path selected = Files.createTempFile(directory, "identity-", ".txt");
        Files.writeString(selected, identity);
        engine.install(selected, "identity");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.lines("identity-ready").equals(List.of(identity)));
    }

    private void consumed(String name, int count) throws Exception {
        assertFalse(engine.exists(name + ".invalid"), name);
        assertEquals(count, engine.lines(name + ".requests").size(), name);
    }

    private Container.ExecResult run(Settings settings) throws Exception {
        return engine.executeSettings(settings, jobId(), false);
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(EbayFulfillmentPeer.SECRET), "client secret leaked");
        assertFalse(output.contains(EbayFulfillmentPeer.ACCESS_KEY), "access key leaked");
        assertFalse(output.contains(EbayFulfillmentPeer.TOKEN), "bearer token leaked");
        assertFalse(output.contains(EbayFulfillmentPeer.REFRESH_TOKEN), "refresh token leaked");
        assertFalse(
                output.contains(EbayFulfillmentPeer.SECOND_TOKEN), "renewed bearer token leaked");
        assertFalse(
                output.contains(
                        Base64.getEncoder()
                                .encodeToString(
                                        (EbayFulfillmentPeer.ACCESS_KEY
                                                        + ":"
                                                        + EbayFulfillmentPeer.SECRET)
                                                .getBytes(StandardCharsets.US_ASCII))),
                "Basic credentials leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
        consumed(settings.name, steps.size());
        assertRows(settings.name, List.of());
    }

    private static String jobId() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static String identity(String name, String hostname) throws Exception {
        Path store = directory.resolve(name + ".p12");
        Process keytool =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "keytool")
                                        .toString(),
                                "-genkeypair",
                                "-alias",
                                "api",
                                "-keyalg",
                                "RSA",
                                "-keysize",
                                "2048",
                                "-validity",
                                "7",
                                "-dname",
                                "CN=" + hostname.split(",")[0],
                                "-ext",
                                "SAN=dns:" + hostname,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                EbayFulfillmentPeer.PASSWORD,
                                "-keypass",
                                EbayFulfillmentPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EbayFulfillmentPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return Files.readString(directory.resolve(name + ".pem"));
    }

    /**
     * Passes one native order-scan configuration with synthetic seller consent credentials.
     *
     * <p>Source arguments are rendered as a JSON object in the runtime HOCON fixture.
     */
    private static final class Settings {
        final String name;
        String trust = EbayFulfillmentIT.trust,
                config = "/ebayfulfillment.conf",
                start = FIRST,
                end = LAST,
                environment = "production",
                secret = EbayFulfillmentPeer.SECRET,
                override;
        Object overrideValue;
        int page = 200,
                pages = 10000,
                bytes = 16777216,
                connect = 10000,
                timeout = 30000,
                operation = 120000,
                retries = 0,
                retryDelay = 60000;

        Settings(String name) {
            this.name = name;
        }

        ObjectNode source() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("parallelism", 1)
                            .put("plugin_output", "ebayfulfillment_rows")
                            .put("client_id", EbayFulfillmentPeer.ACCESS_KEY)
                            .put("client_secret", secret)
                            .put("refresh_token", EbayFulfillmentPeer.REFRESH_TOKEN)
                            .put("environment", environment)
                            .put("tls_trust_certificate", trust)
                            .put("page_size", page)
                            .put("max_pages", pages)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (start != null) source.put("start_date", start);
            if (end != null) source.put("end_date", end);
            if (override != null) {
                if (overrideValue instanceof Integer) source.put(override, (Integer) overrideValue);
                else source.put(override, (String) overrideValue);
            }
            return source;
        }
    }
    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/ebayfulfillment-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        private Container.ExecResult executeSettings(
                Settings settings, String jobId, boolean restore)
                throws IOException, InterruptedException {
            // Discovery reads the template before CLI variables are applied. Its source must
            // always be a concrete plugin object, not an unresolved substitution.
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    settings.config,
                    getConnectorModulePath(),
                    getConnectorNamePrefix(),
                    getConnectorType(),
                    SEATUNNEL_HOME);
            String template =
                    Files.readString(ContainerUtil.getResourcesFile(settings.config).toPath());
            String document =
                    template.replace(
                            "EbayFulfillment { parallelism = 1 }",
                            "EbayFulfillment " + settings.source());
            if (document.equals(template)) {
                throw new IOException("Missing EbayFulfillment source in the fixture template");
            }
            Path config = Files.createTempFile(fixtures, "ebay-job-", ".conf");
            String file = config.getFileName().toString();
            try {
                Files.writeString(config, document);
                install(config, file);
            } finally {
                Files.deleteIfExists(config);
            }
            List<String> command =
                    new ArrayList<>(
                            List.of(
                                    Path.of(SEATUNNEL_HOME, "bin", getStartShellName()).toString(),
                                    "--config",
                                    PEER + "/" + file,
                                    restore ? getRestoreCommand() : "--set-job-id",
                                    jobId,
                                    "-i",
                                    "api.output=" + settings.name));
            command.addAll(getExtraStartShellCommands());
            return executeCommand(server, command);
        }

        /**
         * Passes entry-point variables as argv rather than a logged shell command.
         *
         * <p>This also preserves reserved characters in test credentials and timestamp options.
         */
        @Override
        protected Container.ExecResult executeCommand(
                GenericContainer<?> container, List<String> command)
                throws IOException, InterruptedException {
            return container.execInContainer(command.toArray(new String[0]));
        }

        /**
         * Stages only the owned peer, certificates and existing shaded JSON libraries.
         *
         * <p>The production API alias resolves to loopback only inside this container.
         */
        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            container.withExtraHost(EbayFulfillmentPeer.HOST, "127.0.0.1");
            container.withExtraHost(EbayFulfillmentPeer.SANDBOX_HOST, "127.0.0.1");
            container.withExtraHost("ebayfulfillment-trap.invalid", "127.0.0.1");
            for (String name :
                    List.of(
                            "trusted.p12",
                            "wrong-name.p12",
                            "trusted.pem",
                            "untrusted.pem",
                            "wrong-name.pem")) {
                container.withCopyFileToContainer(
                        MountableFile.forHostPath(fixtures.resolve(name)), PEER + "/" + name);
            }
            try {
                stage(container, EbayFulfillmentPeer.class);
                stage(container, EbayFulfillmentRecoveryProbe.class);
                Set<Path> jars = new HashSet<>();
                for (Class<?> type :
                        List.of(ObjectMapper.class, JsonFactory.class, JsonProperty.class)) {
                    Path jar =
                            Path.of(
                                    type.getProtectionDomain()
                                            .getCodeSource()
                                            .getLocation()
                                            .toURI());
                    if (jars.add(jar)) {
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(jar),
                                PEER + "/libs/" + jar.getFileName());
                    }
                }
            } catch (URISyntaxException failure) {
                throw new IOException("Cannot stage the Java EbayFulfillment fixture", failure);
            }
        }

        private static void stage(GenericContainer<?> container, Class<?> type)
                throws IOException, URISyntaxException {
            Path folder = Path.of(type.getResource("").toURI());
            try (DirectoryStream<Path> files =
                    Files.newDirectoryStream(folder, type.getSimpleName() + "*.class")) {
                for (Path file : files) {
                    container.withCopyFileToContainer(
                            MountableFile.forHostPath(file),
                            PEER
                                    + "/classes/"
                                    + type.getPackage().getName().replace('.', '/')
                                    + "/"
                                    + file.getFileName());
                }
            }
        }

        private Container.ExecResult peer() throws Exception {
            return server.execInContainer(
                    "java",
                    "-cp",
                    PEER + "/classes:" + PEER + "/libs/*",
                    EbayFulfillmentPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/ebayfulfillment.conf",
                    getConnectorModulePath(),
                    getConnectorNamePrefix(),
                    getConnectorType(),
                    SEATUNNEL_HOME);
            return server.execInContainer(
                    "java",
                    "-cp",
                    PEER
                            + "/classes:"
                            + PEER
                            + "/libs/*:/tmp/seatunnel/lib/*:/tmp/seatunnel/connectors/*",
                    EbayFulfillmentRecoveryProbe.class.getName(),
                    PEER + "/trusted.pem",
                    mode);
        }

        private void install(Path file, String name) {
            server.copyFileToContainer(MountableFile.forHostPath(file), PEER + "/" + name);
        }

        private void touch(String name) throws Exception {
            success(server.execInContainer("touch", PEER + "/" + name));
        }

        private boolean exists(String name) throws Exception {
            return server.execInContainer("test", "-f", PEER + "/" + name).getExitCode() == 0;
        }

        private List<String> lines(String name) throws Exception {
            if (!exists(name)) {
                return Collections.emptyList();
            }
            Container.ExecResult result = server.execInContainer("cat", PEER + "/" + name);
            success(result);
            return linesOf(result.getStdout());
        }

        private List<String> rows(String name) throws Exception {
            String path = "/tmp/seatunnel_mnt/ebayfulfillment-" + name;
            Container.ExecResult result =
                    server.execInContainer(
                            "sh",
                            "-c",
                            "if [ -d "
                                    + path
                                    + " ]; then find "
                                    + path
                                    + " -maxdepth 1 -type f -name 'receipt_*' -exec sh -c 'for f do cat \"$f\"; printf \"\\n\"; done' sh {} +; fi");
            success(result);
            return linesOf(result.getStdout());
        }

        private long completedAcrossPipelines(String id) throws Exception {
            URI uri =
                    new URI(
                            "http",
                            null,
                            server.getHost(),
                            server.getMappedPort(8080),
                            "/jobs/checkpoints/" + id,
                            null,
                            null);
            HttpResponse<String> response =
                    checkpoints.send(
                            HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).build(),
                            BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                return 0L;
            }
            long completed = 0L;
            for (JsonNode pipeline : JSON.readTree(response.body()).path("pipelines")) {
                completed += pipeline.path("counts").path("completed").asLong();
            }
            return completed;
        }

        private static List<String> linesOf(String output) {
            List<String> result = new ArrayList<>();
            for (String line : output.split("\\R")) {
                if (!line.isBlank()) {
                    result.add(line);
                }
            }
            return result;
        }
    }
}
