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
package org.apache.seatunnel.e2e.connector.eventzilla;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaRecoveryProbe;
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
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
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
 * Verifies six native families, event discovery and exact offset recovery through real Zeta jobs.
 *
 * <p>Independent TLS fixtures assert endpoint-specific query shapes and fingerprinted replay
 * without a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EventzillaIT extends TestSuiteBase {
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
        trust = identity("trusted", EventzillaPeer.HOST);
        wrongTrust = identity("untrusted", EventzillaPeer.HOST);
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

    private static final String EXTRA =
            ",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"";

    @Test
    void readsAllSixFamiliesWithNativeHeadersOwnershipAndCompletePayloads() throws Exception {
        Settings s = new Settings("six-families");
        s.resources = null;
        String event = numeric("9007199254740993", EXTRA),
                attendee =
                        numeric(
                                "2",
                                ",\"event_id\":9007199254740993,\"bar_code\":\"A-1\",\"questions\":[{\"questions\":\"Name\",\"answer\":null}]"),
                category = "{\"category\":\"Business\"}",
                ticket = numeric("3", ",\"price\":\"19.95\",\"is_visible\":false"),
                user = numeric("4", ",\"email\":null"),
                transaction =
                        "{\"refno\":\"order+/=\",\"event_id\":9007199254740993,\"transaction_amount\":123456789012345678.12345678900,\"transaction_status\":\"completed\"}";
        program(
                s.name,
                List.of(
                        page("events", null, 0, 100, 100, 1, event),
                        array("attendees", "9007199254740993", attendee),
                        array("categories", null, category),
                        array("tickets", "9007199254740993", ticket),
                        page("users", null, 0, 100, 100, 1, user),
                        page("transactions", "9007199254740993", 0, 100, 100, 1, transaction)));
        success(run(s));
        consumed(s.name, 6);
        assertRows(
                s.name,
                List.of(
                        expected("events", "9007199254740993", "9007199254740993", event),
                        expected("attendees", "9007199254740993", "2", attendee),
                        expected("categories", null, "Business", category),
                        expected("tickets", "9007199254740993", "3", ticket),
                        expected("users", null, "4", user),
                        expected("transactions", "9007199254740993", "order+/=", transaction)));
    }

    @Test
    void readsTransactionListReferencesAndRejectsInvalidPrimaryReferences() throws Exception {
        Settings s = new Settings("transaction-references");
        s.resources = "transactions";
        String documented = "{\"transaction_ref\":\"native-1\",\"event_id\":1}";
        String legacy = "{\"refno\":\"legacy-2\",\"event_id\":1}";
        String both = "{\"transaction_ref\":\"native-3\",\"refno\":\"legacy-3\",\"event_id\":1}";
        program(
                s.name,
                List.of(
                        page("events", null, 0, 100, 100, 1, numeric("1", "")),
                        page("transactions", "1", 0, 100, 100, 3, documented, legacy, both)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(
                        expected("transactions", "1", "native-1", documented),
                        expected("transactions", "1", "legacy-2", legacy),
                        expected("transactions", "1", "native-3", both)));
        int i = 0;
        for (String invalid :
                List.of(
                        "{}",
                        "{\"transaction_ref\":null,\"refno\":\"legacy\"}",
                        "{\"transaction_ref\":1,\"refno\":\"legacy\"}")) {
            Settings bad = new Settings("invalid-transaction-reference-" + i++);
            bad.resources = "transactions";
            fails(
                    bad,
                    List.of(
                            page("events", null, 0, 100, 100, 1, numeric("1", "")),
                            page("transactions", "1", 0, 100, 100, 2, documented, invalid)),
                    "Eventzilla");
        }
    }

    @Test
    void discoversHiddenDistinctEventsAndReadsFullArraysBeyondThePagingLimit() throws Exception {
        Settings s = new Settings("hidden-events");
        s.resources = "tickets";
        String ticket = numeric("1", EXTRA);
        program(
                s.name,
                List.of(
                        page(
                                "events",
                                null,
                                0,
                                100,
                                100,
                                2,
                                numeric("10", ""),
                                numeric("10.0", "")),
                        array("tickets", "10", ticket)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("tickets", "10", "1", ticket)));
        Settings empty = new Settings("no-events");
        empty.resources = "attendees";
        program(empty.name, List.of(page("events", null, 0, 100, 100, 0)));
        success(run(empty));
        consumed(empty.name, 1);
        assertRows(empty.name, List.of());
        Settings directory = new Settings("unpaged-directory");
        directory.page = 1;
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            String raw =
                    JSON.createObjectNode()
                            .put("category", "category-" + i)
                            .put("label", "数据")
                            .toString();
            rows.add(raw);
            wanted.add(expected("categories", null, "category-" + i, raw));
        }
        program(directory.name, List.of(array("categories", null, rows.toArray(new String[0]))));
        success(run(directory));
        consumed(directory.name, 1);
        assertRows(directory.name, wanted);
    }

    @Test
    void advancesByReturnedRowsAndUsesNativeTotalRatherThanShortPageLength() throws Exception {
        Settings s = new Settings("native-offset");
        s.resources = "users";
        String a = numeric("1", ""), b = numeric("2", "");
        program(
                s.name,
                List.of(
                        page("users", null, 0, 100, 1, 2, a),
                        page("users", null, 1, 100, 1, 2, b)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name, List.of(expected("users", null, "1", a), expected("users", null, "2", b)));
        Settings fallback = new Settings("fallback-offset");
        fallback.resources = "users";
        fallback.page = 1;
        ObjectNode first = page("users", null, 0, 1, 1, 1, a),
                last = page("users", null, 1, 1, 1, 1);
        removePagination(first);
        removePagination(last);
        program(fallback.name, List.of(first, last));
        success(run(fallback));
        consumed(fallback.name, 2);
        assertRows(fallback.name, List.of(expected("users", null, "1", a)));
        Settings emptyMore = new Settings("empty-before-total");
        emptyMore.resources = "users";
        fails(
                emptyMore,
                List.of(page("users", null, 0, 100, 100, 1)),
                "empty page before pagination total");
        Settings fullArray = new Settings("complete-array-metadata");
        ObjectNode complete = array("categories", null, "{\"category\":\"\"}");
        ObjectNode raw = (ObjectNode) JSON.readTree(complete.path("response").asText());
        raw.putArray("pagination").addObject().put("offset", 0).put("limit", 1).put("total", 1);
        complete.put("response", raw.toString());
        program(fullArray.name, List.of(complete));
        success(run(fullArray));
        consumed(fullArray.name, 1);
        assertRows(
                fullArray.name, List.of(expected("categories", null, "", "{\"category\":\"\"}")));
        Settings truncated = new Settings("incomplete-array-metadata");
        ((ObjectNode) raw.path("pagination").get(0)).put("total", 2);
        fails(
                truncated,
                List.of(complete.deepCopy().put("response", raw.toString())),
                "incomplete unpaged response");
    }

    @Test
    void enforcesPageRowAndDiscoveryBoundsWithoutTruncatingOrPublishingAnInvalidPrefix()
            throws Exception {
        Settings budget = new Settings("page-over");
        budget.resources = "users";
        budget.pages = 1;
        fails(
                budget,
                List.of(page("users", null, 0, 100, 100, 2, numeric("1", ""))),
                "max_pages_per_resource");
        Settings exact = new Settings("page-exact");
        exact.resources = "users";
        exact.pages = 1;
        String row = numeric("1", "");
        program(exact.name, List.of(page("users", null, 0, 100, 100, 1, row)));
        success(run(exact));
        consumed(exact.name, 1);
        assertRows(exact.name, List.of(expected("users", null, "1", row)));
        Settings rows = new Settings("rows-over");
        rows.maxRows = 1;
        fails(
                rows,
                List.of(array("categories", null, "{\"category\":\"a\"}", "{\"category\":\"b\"}")),
                "row or page limit");
        Settings eventOver = new Settings("event-over");
        eventOver.resources = "tickets";
        eventOver.events = 1;
        fails(
                eventOver,
                List.of(page("events", null, 0, 100, 100, 2, numeric("1", ""), numeric("2", ""))),
                "max_events");
        Settings eventExact = new Settings("event-exact");
        eventExact.resources = "tickets";
        eventExact.events = 1;
        program(
                eventExact.name,
                List.of(
                        page("events", null, 0, 100, 100, 1, numeric("1", "")),
                        array("tickets", "1", row)));
        success(run(eventExact));
        consumed(eventExact.name, 2);
        assertRows(eventExact.name, List.of(expected("tickets", "1", "1", row)));
        int i = 0;
        for (String id : List.of("1e129", "1e1000000000", "1e-129")) {
            Settings bad = new Settings("numeric-limit-" + i++);
            bad.resources = "users";
            fails(
                    bad,
                    List.of(
                            page("users", null, 0, 100, 100, 2)
                                    .put(
                                            "response",
                                            "{\"users\":[{\"id\":1},{\"id\":" + id + "}]}")),
                    "Eventzilla");
        }
        Settings blank = new Settings("blank-transaction-id");
        blank.resources = "transactions";
        String transaction = "{\"refno\":\"\",\"event_id\":1,\"transaction_amount\":\"0\"}";
        program(
                blank.name,
                List.of(
                        page("events", null, 0, 100, 100, 1, numeric("1", "")),
                        page("transactions", "1", 0, 100, 100, 1, transaction)));
        success(run(blank));
        consumed(blank.name, 2);
        assertRows(blank.name, List.of(expected("transactions", "1", "", transaction)));
    }

    @Test
    void rejectsMalformedPaginationIdentityAndEventOwnershipBeforePagePublication()
            throws Exception {
        int i = 0;
        for (String metadata :
                List.of(
                        "{}",
                        "[{}]",
                        "[{\"offset\":1,\"limit\":100,\"total\":2}]",
                        "[{\"offset\":0,\"limit\":0,\"total\":2}]",
                        "[{\"offset\":0,\"limit\":101,\"total\":2}]",
                        "[{\"offset\":0,\"limit\":100,\"total\":1}]",
                        "[{\"offset\":0,\"limit\":100,\"total\":\"2\"}]",
                        "[{\"offset\":0,\"limit\":100,\"total\":2},{\"offset\":0,\"limit\":100,\"total\":2}]")) {
            Settings s = new Settings("bad-pagination-" + i++);
            s.resources = "users";
            ObjectNode step =
                    page("users", null, 0, 100, 100, 2, numeric("1", ""), numeric("2", ""));
            ObjectNode raw = (ObjectNode) JSON.readTree(step.path("response").asText());
            raw.set("pagination", JSON.readTree(metadata));
            fails(s, List.of(step.put("response", raw.toString())), "pagination");
        }
        for (String invalid : List.of("{}", "{\"id\":null}", "{\"id\":\"1\"}", "[]")) {
            Settings s = new Settings("bad-id-" + i++);
            s.resources = "users";
            fails(
                    s,
                    List.of(page("users", null, 0, 100, 100, 2, numeric("1", ""), invalid)),
                    "Eventzilla");
        }
        for (String invalid : List.of("{}", "{\"category\":null}", "{\"category\":1}"))
            fails(
                    new Settings("bad-category-" + i++),
                    List.of(array("categories", null, "{\"category\":\"valid\"}", invalid)),
                    "category");
        for (String invalid : List.of("[]", "{}", "{\"error_code\":\"private-provider-message\"}"))
            fails(
                    new Settings("bad-envelope-" + i++),
                    List.of(array("categories", null).put("response", invalid)),
                    "Eventzilla");
        Settings parent = new Settings("fractional-event-id");
        parent.resources = "tickets";
        fails(
                parent,
                List.of(page("events", null, 0, 100, 100, 1, numeric("1.5", ""))),
                "event id");
        Settings owner = new Settings("wrong-owner");
        owner.resources = "attendees";
        fails(
                owner,
                List.of(
                        page("events", null, 0, 100, 100, 1, numeric("1", "")),
                        array("attendees", "1", numeric("2", ",\"event_id\":2"))),
                "ownership");
    }

    @Test
    void validatesCredentialsResourceSelectionAndFiniteOptionsBeforeRemoteTraffic()
            throws Exception {
        for (String key :
                List.of(
                        "page_size",
                        "max_pages_per_resource",
                        "max_events",
                        "max_rows_per_response",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms",
                        "max_retry_delay_ms")) {
            Settings s = new Settings("option-" + key);
            s.override = key;
            s.overrideValue = 0;
            fails(s, List.of(), key);
        }
        Settings token = new Settings("empty-key");
        token.override = "api_key";
        token.overrideValue = "";
        fails(token, List.of(), "api_key");
        Settings page = new Settings("page-101");
        page.page = 101;
        fails(page, List.of(), "page_size");
        for (String resource : List.of("unknown", "users,users")) {
            Settings s = new Settings("resource-" + resource.length());
            s.resources = resource;
            fails(s, List.of(), "resources");
        }
    }

    @Test
    void retriesOnlyEligibleGetsAndBoundsAdviceWithoutExposingCredentialsOrBodies()
            throws Exception {
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("retry-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            array("categories", null).put("status", status).put("Retry-After", "1"),
                            array("categories", null)));
            success(run(s));
            consumed(s.name, 2);
            delayAtLeast(s.name, 1000);
        }
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            array("categories", null)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings huge = new Settings("huge-advice");
        huge.retries = 3;
        fails(
                huge,
                List.of(array("categories", null).put("status", 429).put("Retry-After", "99999")),
                "retry delay exceeds");
        Settings disconnected = new Settings("disconnect");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(
                        array("categories", null).put("mode", "disconnect"),
                        array("categories", null)));
        success(run(disconnected));
        consumed(disconnected.name, 2);
        fails(
                new Settings("redirect"),
                List.of(array("categories", null).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsWireDecodedJsonUtf8MediaAndInvalidSuccessfulResponsesWithoutReplay()
            throws Exception {
        String empty = array("categories", null).path("response").asText(),
                exact = empty + " ".repeat(1024 - empty.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("exact-" + mode);
            s.bytes = 1024;
            program(
                    s.name,
                    List.of(array("categories", null).put("response", exact).put("mode", mode)));
            success(run(s));
            consumed(s.name, 1);
            Settings over = new Settings("over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(
                            array("categories", null)
                                    .put("response", exact + " ")
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings s = new Settings("stored-" + chunked);
            s.bytes = 1024;
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            array("categories", null)
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("gzip-" + mode);
            s.retries = 3;
            fails(s, List.of(array("categories", null).put("mode", mode)), "Eventzilla");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    new Settings("mime-" + mime.length()),
                    List.of(array("categories", null).put("mime", mime)),
                    "Eventzilla");
        fails(
                new Settings("utf8"),
                List.of(
                        array("categories", null)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw : List.of("{\"categories\":[],\"categories\":[]}", empty + " {}"))
            fails(
                    new Settings("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(array("categories", null).put("response", raw)),
                    "JSON");
        fails(
                new Settings("depth"),
                List.of(
                        array(
                                "categories",
                                null,
                                category(
                                        "nested",
                                        ",\"nested\":" + "[".repeat(95) + "0" + "]".repeat(95)))),
                "JSON");
    }

    @Test
    void verifiesTlsAndClosesActiveSocketsBeforeCancellationAndDeadlineCleanup() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        Settings s = new Settings("cancel");
        program(s.name, List.of(array("categories", null).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        assertRows(s.name, List.of());
        Settings headers = new Settings("header-deadline");
        headers.timeout = 1000;
        headers.operation = 1000;
        fails(headers, List.of(array("categories", null).put("delay_ms", 2500)), "deadline");
        Settings body = new Settings("body-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(body, List.of(array("categories", null).put("mode", "trickle")), "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnect"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void restoresCommittedEventDiscoveryWithoutFetchingTheParentListAgain() throws Exception {
        Settings s = new Settings("discovery-savepoint");
        s.resources = "attendees";
        String raw = numeric("2", EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("events", null, 0, 100, 100, 1, numeric("1", "")),
                                array("attendees", "1", raw).put("mode", "partial")));
        program("discovery-restored", List.of(array("attendees", "1", raw)));
        success(s.runJob(engine, id, true));
        consumed("discovery-restored", 1);
        assertRows(s.name, List.of(expected("attendees", "1", "2", raw)));
    }

    @Test
    void restoresPendingParentAndReportedOffsetWithoutReplayingCommittedRows() throws Exception {
        Settings parent = new Settings("parent-savepoint");
        parent.resources = "tickets";
        String a = numeric("1", ""), b = numeric("2", "");
        String parentId =
                saveBlocked(
                        parent,
                        List.of(
                                page(
                                        "events",
                                        null,
                                        0,
                                        100,
                                        100,
                                        2,
                                        numeric("10", ""),
                                        numeric("20", "")),
                                array("tickets", "10", a),
                                array("tickets", "20", b).put("mode", "partial")));
        program("parent-restored", List.of(array("tickets", "20", b)));
        success(parent.runJob(engine, parentId, true));
        consumed("parent-restored", 1);
        assertRows(
                parent.name,
                List.of(expected("tickets", "10", "1", a), expected("tickets", "20", "2", b)));
        Settings offset = new Settings("offset-savepoint");
        offset.resources = "users";
        String offsetId =
                saveBlocked(
                        offset,
                        List.of(
                                page("users", null, 0, 100, 1, 2, a),
                                page("users", null, 1, 100, 1, 2, b).put("mode", "partial")));
        program("offset-restored", List.of(page("users", null, 1, 100, 1, 2, b)));
        success(offset.runJob(engine, offsetId, true));
        consumed("offset-restored", 1);
        assertRows(
                offset.name,
                List.of(expected("users", null, "1", a), expected("users", null, "2", b)));
    }

    @Test
    void restoresTerminalStateWithoutFurtherRequestsOrDuplicateOutput() throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/eventzilla-terminal.conf";
        String raw = category("Business", EXTRA);
        program(s.name, List.of(array("categories", null, raw)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
        try {
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    engine.lines(s.name + ".requests").size() == 1
                                            && engine.completedAcrossPipelines(id) >= 4);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        program("terminal-restored", List.of());
        Future<Container.ExecResult> restored = tasks.submit(() -> s.runJob(engine, id, true));
        try {
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) >= 4);
            success(engine.cancelJob(id));
            restored.get(30, TimeUnit.SECONDS);
        } finally {
            if (!restored.isDone()) {
                engine.cancelJob(id);
                restored.cancel(true);
            }
        }
        consumed("terminal-restored", 0);
        assertRows(s.name, List.of(expected("categories", null, "Business", raw)));
    }

    @Test
    void checksPartialUserEventAndAttendeeReplayFullMetadataDigestsCopiesAndZeroWork()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "event-partial",
                        "attendee-partial",
                        "changed-prefix",
                        "changed-suffix",
                        "changed-pagination",
                        "changed-envelope",
                        "reordered-object")) {
            boolean event = mode.equals("event-partial"),
                    attendee = mode.equals("attendee-partial");
            String resource = event ? "events" : attendee ? "attendees" : "users",
                    parent = attendee ? "100" : null;
            List<String> rows = new ArrayList<>();
            for (int i = 1; i <= 33; i++)
                rows.add(numeric(Integer.toString(i), ",\"marker\":\"synthetic-response-record\""));
            ObjectNode first =
                    attendee
                            ? array(resource, parent, rows.toArray(new String[0]))
                            : page(resource, null, 0, 100, 100, 33, rows.toArray(new String[0]));
            ObjectNode envelope = (ObjectNode) JSON.readTree(first.path("response").asText());
            envelope.putArray("unselected_metadata").addObject().put("marker", "unselected");
            first.put("response", envelope.toString());
            ObjectNode second = first.deepCopy();
            ObjectNode replay = (ObjectNode) JSON.readTree(second.path("response").asText());
            if (mode.equals("changed-prefix"))
                ((ObjectNode) replay.path(resource).get(0)).put("marker", "changed");
            if (mode.equals("changed-suffix"))
                ((ObjectNode) replay.path(resource).get(32)).put("marker", "changed");
            if (mode.equals("changed-pagination"))
                ((ObjectNode) replay.path("pagination").get(0)).put("total", 34);
            if (mode.equals("changed-envelope"))
                ((ObjectNode) replay.path("unselected_metadata").get(0)).put("marker", "changed");
            if (mode.equals("reordered-object")) {
                ArrayNode array = (ArrayNode) replay.path(resource);
                for (int i = 0; i < array.size(); i++) {
                    JsonNode row = array.get(i);
                    array.set(
                            i,
                            JSON.createObjectNode()
                                    .put("marker", "synthetic-response-record")
                                    .set("id", row.get("id")));
                }
                ObjectNode reordered = JSON.createObjectNode();
                List<String> keys = new ArrayList<>();
                replay.fieldNames().forEachRemaining(keys::add);
                Collections.reverse(keys);
                for (String key : keys) reordered.set(key, replay.get(key));
                replay = reordered;
            }
            second.put("response", replay.toString());
            List<ObjectNode> steps = new ArrayList<>();
            if (attendee) steps.add(page("events", null, 0, 100, 100, 1, numeric("100", "")));
            steps.add(first);
            steps.add(second);
            program("probe-" + mode, steps);
            success(engine.probe(mode));
            consumed("probe-" + mode, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String numeric(String id, String extra) {
        return "{\"id\":" + id + extra + "}";
    }

    private static String category(String value, String extra) {
        return "{\"category\":" + JSON.getNodeFactory().textNode(value) + extra + "}";
    }

    private static JsonNode expected(String resource, String event, String id, String raw)
            throws IOException {
        ObjectNode row = JSON.createObjectNode().put("resource", resource).put("id", id);
        if (event == null) row.putNull("event_id");
        else row.put("event_id", event);
        row.set("record", JSON.readTree(raw));
        return row;
    }

    private static ObjectNode array(String resource, String event, String... rows) {
        String path;
        switch (resource) {
            case "events":
            case "categories":
            case "users":
                path = "/api/v2/" + resource;
                break;
            case "attendees":
            case "tickets":
            case "transactions":
                path = "/api/v2/events/" + event + "/" + resource;
                break;
            default:
                throw new IllegalArgumentException("unknown independent fixture resource");
        }
        ObjectNode raw = JSON.createObjectNode();
        ArrayNode values = raw.putArray(resource);
        for (String item : rows)
            try {
                values.add(JSON.readTree(item));
            } catch (IOException bad) {
                throw new IllegalArgumentException("invalid independent fixture", bad);
            }
        return JSON.createObjectNode().put("path", path).put("response", raw.toString());
    }

    private static ObjectNode page(
            String resource,
            String event,
            long offset,
            int requestLimit,
            int nativeLimit,
            long total,
            String... rows) {
        ObjectNode step = array(resource, event, rows);
        step.putObject("query")
                .put("offset", Long.toString(offset))
                .put("limit", Integer.toString(requestLimit));
        try {
            ObjectNode raw = (ObjectNode) JSON.readTree(step.path("response").asText());
            raw.putArray("pagination")
                    .addObject()
                    .put("offset", offset)
                    .put("limit", nativeLimit)
                    .put("total", total);
            step.put("response", raw.toString());
        } catch (IOException bad) {
            throw new IllegalArgumentException("invalid independent fixture", bad);
        }
        return step;
    }

    private static void removePagination(ObjectNode step) throws IOException {
        ObjectNode raw = (ObjectNode) JSON.readTree(step.path("response").asText());
        raw.remove("pagination");
        step.put("response", raw.toString());
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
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
            assertTrue(parsed.isObject() && parsed.size() == 4, line);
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
        return settings.runJob(engine, jobId(), false);
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(EventzillaPeer.SECRET), "native API key leaked");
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
                                EventzillaPeer.PASSWORD,
                                "-keypass",
                                EventzillaPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EventzillaPeer.PASSWORD.toCharArray());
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
     * Supplies native resource selections and finite event/offset budgets.
     *
     * <p>Synthetic API keys are passed as individual command arguments.
     */
    private static final class Settings {
        final String name;
        String trust = EventzillaIT.trust,
                config = "/eventzilla.conf",
                resources = "categories",
                override;
        Object overrideValue;
        int page = 100,
                pages = 10000,
                events = 10000,
                maxRows = 20000,
                bytes = 16777216,
                connect = 10000,
                timeout = 30000,
                operation = 120000,
                retries = 0,
                retryDelay = 60000;

        Settings(String name) {
            this.name = name;
        }

        private Container.ExecResult runJob(Engine engine, String id, boolean restore)
                throws Exception {
            // The container discovers plugins before the CLI applies job variables.
            Path template = ContainerUtil.getResourcesFile(config).toPath();
            String document = Files.readString(template);
            String marker = "Eventzilla {}";
            if (!document.contains(marker)) {
                throw new IOException("Missing Eventzilla source in " + config);
            }
            Path job = Files.createTempFile(template.getParent(), "eventzilla-job-", ".conf");
            try {
                Files.writeString(job, document.replace(marker, "Eventzilla " + source()));
                String resource = "/" + job.getFileName();
                String[] variables = {"api.output=" + name, "api.api_key=" + EventzillaPeer.SECRET};
                return restore
                        ? engine.restoreJob(resource, id, variables)
                        : engine.executeJob(resource, id, variables);
            } finally {
                Files.deleteIfExists(job);
            }
        }

        private ObjectNode source() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("parallelism", 1)
                            .put("plugin_output", "eventzilla_rows")
                            .put("api_key", "${api.api_key}")
                            .put("tls_trust_certificate", trust)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
                            .put("max_events", events)
                            .put("max_rows_per_response", maxRows)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (resources != null) {
                ArrayNode selected = source.putArray("resources");
                for (String resource : resources.split(",")) selected.add(resource);
            }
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
        private static final String PEER = "/tmp/eventzilla-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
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
            container.withExtraHost(EventzillaPeer.HOST, "127.0.0.1");
            container.withExtraHost("eventzilla-trap.invalid", "127.0.0.1");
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
                stage(container, EventzillaPeer.class);
                stage(container, EventzillaRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Eventzilla fixture", failure);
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
                    EventzillaPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/eventzilla.conf",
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
                    EventzillaRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/eventzilla-" + name;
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
