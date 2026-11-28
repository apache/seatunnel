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
package org.apache.seatunnel.e2e.connector.drip;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.drip.DripRecoveryProbe;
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
 * Verifies all native Drip list resources through the real Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify account discovery, numeric pagination and fingerprinted
 * snapshot recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DripIT extends TestSuiteBase {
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
        trust = identity("trusted", DripPeer.HOST);
        wrongTrust = identity("untrusted", DripPeer.HOST);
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

    private static final String A = "700001";
    private static final String B = "700002";
    private static final String ACCOUNT_A = "{\"id\":\"700001\",\"name\":\"European tenant\"}";
    private static final String ACCOUNT_B = "{\"id\":\"700002\",\"name\":\"Second tenant\"}";
    private static final String USER =
            "{\"email\":\"reader@example.test\",\"name\":\"Synthetic 👩\",\"time_zone\":\"UTC\"}";
    private static final String RECORD =
            "{\"id\":\"shared-id\",\"links\":{\"account\":\"700001\"},\"metadata\":{\"nullable\":null,\"nested\":[false,[\"数据\"]],\"large\":9223372036854775808,\"precise\":123456789.12345678900},\"href\":\"https://drip-trap.invalid/private\"}";
    private static final String RECORD_B =
            "{\"id\":\"shared-id\",\"links\":{\"account\":\"700002\"},\"status\":\"active\"}";

    @Test
    void readsAllElevenResourcesForTwoDiscoveredAccountsUsingTheirNativeWireContracts()
            throws Exception {
        Settings s = new Settings("all-resources");
        s.pageSize = 2;
        List<ObjectNode> calls = new ArrayList<>();
        List<JsonNode> rows = new ArrayList<>();
        calls.add(accounts(ACCOUNT_A, ACCOUNT_B));
        rows.add(expected("accounts", A, A, ACCOUNT_A));
        rows.add(expected("accounts", B, B, ACCOUNT_B));
        calls.add(page(A, "broadcasts", 1, 2, 2, 2, RECORD));
        calls.add(page(A, "broadcasts", 2, 2, 2, 2, "{\"id\":\"broadcast-tail\"}"));
        calls.add(page(B, "broadcasts", 1, 2, 0, 0));
        rows.add(expected("broadcasts", A, "shared-id", RECORD));
        rows.add(expected("broadcasts", A, "broadcast-tail", "{\"id\":\"broadcast-tail\"}"));
        calls.add(page(A, "campaigns", 1, null, 2, 2, RECORD));
        calls.add(page(A, "campaigns", 2, null, 2, 2, "{\"id\":\"series-tail\"}"));
        calls.add(page(B, "campaigns", 1, null, 1, 1, RECORD_B));
        rows.add(expected("campaigns", A, "shared-id", RECORD));
        rows.add(expected("campaigns", A, "series-tail", "{\"id\":\"series-tail\"}"));
        rows.add(expected("campaigns", B, "shared-id", RECORD_B));
        calls.add(user(USER));
        rows.add(expected("users", null, "reader@example.test", USER));
        calls.add(page(A, "workflows", 1, null, 1, 1, RECORD));
        calls.add(page(B, "workflows", 1, null, 2, 2, RECORD_B));
        calls.add(page(B, "workflows", 2, null, 2, 2, "{\"id\":\"workflow-tail\"}"));
        rows.add(expected("workflows", A, "shared-id", RECORD));
        rows.add(expected("workflows", B, "shared-id", RECORD_B));
        rows.add(expected("workflows", B, "workflow-tail", "{\"id\":\"workflow-tail\"}"));
        calls.add(page(A, "subscribers", 1, 2, 1, 1, RECORD));
        calls.add(page(B, "subscribers", 1, 2, 1, 1, RECORD_B));
        rows.add(expected("subscribers", A, "shared-id", RECORD));
        rows.add(expected("subscribers", B, "shared-id", RECORD_B));
        calls.add(list(A, "custom_field_identifiers", "\"first_name\"", "\"汉 字\""));
        calls.add(list(B, "custom_field_identifiers", "\"first_name\""));
        rows.add(expected("custom_fields", A, "first_name", "\"first_name\""));
        rows.add(expected("custom_fields", A, "汉 字", "\"汉 字\""));
        rows.add(expected("custom_fields", B, "first_name", "\"first_name\""));
        calls.add(list(A, "goals", RECORD));
        calls.add(list(B, "goals", RECORD_B));
        rows.add(expected("conversions", A, "shared-id", RECORD));
        rows.add(expected("conversions", B, "shared-id", RECORD_B));
        String action = "Started \"a\" trial";
        String encodedAction = JSON.writeValueAsString(action);
        calls.add(page(A, "event_actions", 1, 2, 2, 2, encodedAction));
        calls.add(page(A, "event_actions", 2, 2, 2, 2, "\"购买 🧪\""));
        calls.add(page(B, "event_actions", 1, 2, 1, 1, "\"Signed up\""));
        rows.add(expected("events", A, action, encodedAction));
        rows.add(expected("events", A, "购买 🧪", "\"购买 🧪\""));
        rows.add(expected("events", B, "Signed up", "\"Signed up\""));
        calls.add(list(A, "tags", "\"EU/团队\""));
        calls.add(list(B, "tags"));
        rows.add(expected("tags", A, "EU/团队", "\"EU/团队\""));
        calls.add(list(A, "webhooks", RECORD));
        calls.add(list(B, "webhooks", RECORD_B));
        rows.add(expected("webhooks", A, "shared-id", RECORD));
        rows.add(expected("webhooks", B, "shared-id", RECORD_B));
        program(s.name, calls);
        success(run(s));
        consumed(s.name, calls.size());
        assertRows(s.name, rows);
    }

    @Test
    void discoversParentsForChildrenWithoutEmittingAccountRowsAndSkipsDiscoveryForUsers()
            throws Exception {
        Settings scoped = new Settings("hidden-parents");
        scoped.resources = "tags";
        program(
                scoped.name,
                List.of(
                        accounts(ACCOUNT_A, ACCOUNT_B),
                        list(A, "tags", "\"one\""),
                        list(B, "tags", "\"one\"")));
        success(run(scoped));
        consumed(scoped.name, 3);
        assertRows(
                scoped.name,
                List.of(
                        expected("tags", A, "one", "\"one\""),
                        expected("tags", B, "one", "\"one\"")));

        Settings global = new Settings("users-only");
        global.resources = "users";
        program(global.name, List.of(user(USER)));
        success(run(global));
        consumed(global.name, 1);
        assertRows(global.name, List.of(expected("users", null, "reader@example.test", USER)));

        Settings empty = new Settings("empty-accounts");
        empty.resources = "subscribers,users,webhooks";
        program(empty.name, List.of(accounts(), user(USER)));
        success(run(empty));
        consumed(empty.name, 2);
        assertRows(empty.name, List.of(expected("users", null, "reader@example.test", USER)));
    }

    @Test
    void respectsResourceSpecificPageCapsAndCompletesAtDeclaredPageCount() throws Exception {
        Settings s = new Settings("size-bindings");
        s.resources = "broadcasts,campaigns,subscribers,events";
        s.pageSize = 1000;
        List<ObjectNode> steps =
                List.of(
                        accounts(ACCOUNT_A),
                        page(A, "broadcasts", 1, 100, 2, 2, "{\"id\":\"b1\"}"),
                        page(A, "broadcasts", 2, 100, 2, 2, "{\"id\":\"b2\"}"),
                        page(A, "campaigns", 1, null, 1, 1, RECORD),
                        page(A, "subscribers", 1, 1000, 0, 0),
                        page(A, "event_actions", 1, 1000, 1, 0));
        program(s.name, steps);
        success(run(s));
        consumed(s.name, steps.size());
        assertRows(
                s.name,
                List.of(
                        expected("broadcasts", A, "b1", "{\"id\":\"b1\"}"),
                        expected("broadcasts", A, "b2", "{\"id\":\"b2\"}"),
                        expected("campaigns", A, "shared-id", RECORD)));
    }

    @Test
    void rejectsDuplicateOrUnsafeAccountsBeforeStartingAnyChildTraversal() throws Exception {
        for (String other :
                List.of(
                        ACCOUNT_A,
                        "{\"id\":\"../700002\"}",
                        "{\"id\":700002}",
                        "{\"name\":\"missing\"}")) {
            Settings s = new Settings("bad-parent-" + Math.abs(other.hashCode()));
            s.resources = "tags";
            fails(s, List.of(accounts(ACCOUNT_A, other)), "Drip accounts");
        }
        Settings continuation = new Settings("unexpected-unpaged");
        continuation.resources = "webhooks";
        fails(
                continuation,
                List.of(
                        accounts(ACCOUNT_A),
                        step(
                                "/v2/700001/webhooks",
                                "{\"meta\":{\"total_pages\":2},\"webhooks\":[]}")),
                "unexpected continuation");
    }

    @Test
    void boundsAccountDiscoveryStateAtTenThousandWithoutAnyChildRequest() throws Exception {
        List<String> accounts = new ArrayList<>();
        List<JsonNode> expected = new ArrayList<>();
        for (int index = 1; index <= 10000; index++) {
            String id = Integer.toString(800000 + index);
            String item = "{\"id\":\"" + id + "\"}";
            accounts.add(item);
            expected.add(expected("accounts", id, id, item));
        }
        Settings limit = new Settings("account-limit");
        limit.resources = "accounts";
        program(limit.name, List.of(accounts(accounts.toArray(new String[0]))));
        success(run(limit));
        consumed(limit.name, 1);
        assertRows(limit.name, expected);

        accounts.add("{\"id\":\"810001\"}");
        Settings tooMany = new Settings("account-over-limit");
        tooMany.resources = "tags";
        fails(
                tooMany,
                List.of(accounts(accounts.toArray(new String[0]))),
                "response row limit exceeded");
    }

    @Test
    void rejectsForeignAccountIdentityWithoutLoggingPayload() throws Exception {
        Settings s = new Settings("foreign-account");
        s.resources = "webhooks";
        fails(
                s,
                List.of(accounts(ACCOUNT_A), list(A, "webhooks", RECORD_B)),
                "different or invalid account");
    }

    @Test
    void rejectsInvalidEnvelopeRecordShapesAndSingletonUserCounts() throws Exception {
        List<String> invalid =
                List.of(
                        "{}",
                        "null",
                        "{\"users\":null}",
                        "{\"users\":{}}",
                        "{\"users\":[null]}",
                        "{\"users\":[{}]}",
                        "{\"users\":[{\"email\":3}]}",
                        "{\"users\":[],\"users\":[]}",
                        "{\"users\":[]} {}",
                        "{\"users\":[" + USER + "," + USER + "]}");
        for (int i = 0; i < invalid.size(); i++) {
            Settings s = new Settings("invalid-user-" + i);
            s.resources = "users";
            s.attempts = 3;
            fails(s, List.of(step("/v2/user", invalid.get(i))), "Drip");
        }
        Settings wrongTag = new Settings("invalid-tag-shape");
        wrongTag.resources = "tags";
        fails(
                wrongTag,
                List.of(accounts(ACCOUNT_A), list(A, "tags", "\"ok\"", "42")),
                "native record shape");
    }

    @Test
    void rejectsWrongPageCountOrTruncatedTotalsBeforePublishingTheCurrentPage() throws Exception {
        String[] invalid = {
            "{\"subscribers\":[]}",
            "{\"subscribers\":["
                    + RECORD
                    + "],\"meta\":{\"page\":2,\"count\":1,\"total_pages\":2,\"total_count\":2}}",
            "{\"subscribers\":["
                    + RECORD
                    + "],\"meta\":{\"page\":1,\"count\":0,\"total_pages\":1,\"total_count\":1}}",
            "{\"subscribers\":["
                    + RECORD
                    + "],\"meta\":{\"page\":1,\"count\":1,\"total_pages\":1,\"total_count\":2}}",
            "{\"subscribers\":["
                    + RECORD
                    + "],\"meta\":{\"page\":1,\"count\":1,\"total_pages\":2,\"total_count\":1}}",
            "{\"subscribers\":[],\"meta\":{\"page\":1,\"count\":0,\"total_pages\":2,\"total_count\":2}}",
            "{\"subscribers\":["
                    + RECORD
                    + "],\"meta\":{\"page\":1,\"count\":\"1\",\"total_pages\":1,\"total_count\":1}}"
        };
        for (int i = 0; i < invalid.length; i++) {
            Settings s = new Settings("bad-pagination-" + i);
            s.resources = "subscribers";
            fails(
                    s,
                    List.of(
                            accounts(ACCOUNT_A),
                            step("/v2/700001/subscribers", invalid[i])
                                    .put("query", "page=1&per_page=100")),
                    "Drip subscribers");
        }
    }

    @Test
    void rejectsChangingTotalsAdjacentOverlapAndExhaustedLogicalBudget() throws Exception {
        Settings drift = new Settings("drift");
        drift.resources = "subscribers";
        failsAfterPriorPage(
                drift,
                List.of(
                        accounts(ACCOUNT_A),
                        page(A, "subscribers", 1, 100, 2, 2, RECORD),
                        page(A, "subscribers", 2, 100, 2, 3, "{\"id\":\"new\"}")),
                "totals changed");
        Settings overlap = new Settings("overlap");
        overlap.resources = "subscribers";
        failsAfterPriorPage(
                overlap,
                List.of(
                        accounts(ACCOUNT_A),
                        page(A, "subscribers", 1, 100, 2, 2, RECORD),
                        page(A, "subscribers", 2, 100, 2, 2, RECORD)),
                "overlaps the preceding page");
        Settings budget = new Settings("budget");
        budget.resources = "subscribers";
        budget.limit = 2;
        failsAfterPriorPage(
                budget,
                List.of(accounts(ACCOUNT_A), page(A, "subscribers", 1, 100, 2, 2, RECORD)),
                "max_requests exhausted");
    }

    @Test
    void enforcesDecodedBodyMimeAndIntegrityLimitsWithoutRetryingBrokenSuccess() throws Exception {
        Settings gzip = new Settings("gzip-ok");
        gzip.resources = "users";
        program(gzip.name, List.of(user(USER).put("mode", "gzip")));
        success(run(gzip));
        consumed(gzip.name, 1);
        assertRows(gzip.name, List.of(expected("users", null, "reader@example.test", USER)));
        for (String mode : List.of("plain", "gzip", "bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("body-" + mode);
            s.resources = "users";
            s.bytes = 1024;
            s.attempts = 3;
            boolean oversized = mode.equals("plain") || mode.equals("gzip");
            String row =
                    oversized
                            ? "{\"email\":\"reader@example.test\",\"name\":\""
                                    + "数".repeat(400)
                                    + "\"}"
                            : USER;
            fails(
                    s,
                    List.of(user(row).put("mode", mode)),
                    oversized ? "max_response_bytes" : "complete HTTPS response body");
        }
        Settings mime = new Settings("bad-mime");
        mime.resources = "users";
        fails(mime, List.of(user(USER).put("mime", "text/html")), "Content-Type");
        Settings encoding = new Settings("bad-encoding");
        encoding.resources = "users";
        fails(
                encoding,
                List.of(user(USER).put("encoding", "br")),
                "unsupported response compression");
        Settings utf8 = new Settings("bad-utf8");
        utf8.resources = "users";
        fails(
                utf8,
                List.of(
                        step("/v2/user", "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '{',
                                                            '"',
                                                            (byte) 0xc3,
                                                            '(',
                                                            '"',
                                                            ':',
                                                            '1',
                                                            '}'
                                                        }))),
                "invalid UTF-8 JSON response");
    }

    @Test
    void usesPositiveRetryAfterAndHonorsTheDripHourWhenTimingIsAbsent() throws Exception {
        for (String mode : List.of("seconds", "date", "503-zero", "disconnect")) {
            Settings s = new Settings("retry-" + mode);
            s.resources = "users";
            s.attempts = 2;
            ObjectNode first = step("/v2/user", "private-provider-message");
            if (mode.equals("seconds")) first.put("status", 429).put("Retry-After", "1");
            if (mode.equals("date")) first.put("status", 429).put("retry_after_date_seconds", 3);
            if (mode.equals("503-zero")) first.put("status", 503).put("Retry-After", "0");
            if (mode.equals("disconnect")) first.put("mode", "disconnect");
            program(s.name, List.of(first, user(USER)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, List.of(expected("users", null, "reader@example.test", USER)));
            delayAtLeast(s.name, mode.equals("date") ? 1500 : mode.equals("seconds") ? 900 : 175);
        }
        Settings missing = new Settings("quota-no-timing");
        missing.resources = "users";
        missing.attempts = 2;
        missing.timeout = 2000;
        fails(
                missing,
                List.of(step("/v2/user", "").put("status", 429)),
                "retry delay exceeds request deadline");
        Settings longWait = new Settings("quota-too-long");
        longWait.resources = "users";
        longWait.attempts = 2;
        longWait.timeout = 2000;
        fails(
                longWait,
                List.of(step("/v2/user", "").put("status", 429).put("Retry-After", "3600")),
                "retry delay exceeds request deadline");
        Settings bad = new Settings("quota-bad-timing");
        bad.resources = "users";
        bad.attempts = 2;
        fails(
                bad,
                List.of(step("/v2/user", "").put("status", 429).put("Retry-After", "soon")),
                "invalid Retry-After");
    }

    @Test
    void respectsWorkerRequestSpacingAndRejectsPermanentStatusAndRedirects() throws Exception {
        Settings spaced = new Settings("spaced");
        spaced.resources = "tags";
        spaced.spacing = 350;
        program(spaced.name, List.of(accounts(ACCOUNT_A), list(A, "tags")));
        success(run(spaced));
        consumed(spaced.name, 2);
        delayAtLeast(spaced.name, 325);
        assertRows(spaced.name, List.of());
        for (int code : List.of(401, 403, 404, 422)) {
            Settings s = new Settings("permanent-" + code);
            s.resources = "users";
            s.attempts = 3;
            fails(
                    s,
                    List.of(step("/v2/user", "private-provider-message").put("status", code)),
                    "HTTP " + code);
        }
        Settings redirect = new Settings("redirect");
        redirect.resources = "users";
        redirect.attempts = 3;
        fails(
                redirect,
                List.of(step("/v2/user", "").put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void blocksInvalidSettingsAndWrongCertificateBeforeAuthenticatedTraffic() throws Exception {
        Object[][] overrides = {
            {"token", "prefix:invalid"},
            {"endpoint", "http://drip-fixture.invalid"},
            {"endpoint", "https://user:example@drip-fixture.invalid"},
            {"endpoint", "https://drip-fixture.invalid/v2"},
            {"trust_certificate", "invalid-pem"},
            {"page_size", 1001},
            {"max_requests", 0},
            {"max_attempts", 0},
            {"request_timeout_ms", 99},
            {"max_response_bytes", 1023},
            {"min_request_interval_ms", -1}
        };
        for (int i = 0; i < overrides.length; i++) {
            Settings s = new Settings("invalid-option-" + i);
            s.resources = "users";
            s.override = overrides[i][0].toString();
            s.value = overrides[i][1];
            fails(s, List.of(), s.override);
        }
        Settings duplicate = new Settings("duplicate-resource");
        duplicate.resources = "users,users";
        fails(duplicate, List.of(), "resources");
        Settings noTrust = new Settings("custom-without-trust");
        noTrust.resources = "users";
        noTrust.trust = null;
        fails(noTrust, List.of(), "trust_certificate");
        Settings untrusted = new Settings("untrusted");
        untrusted.resources = "users";
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "TLS certificate or hostname validation failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name");
        wrong.resources = "users";
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "TLS certificate or hostname validation failed");
        selectIdentity("trusted");
    }

    @Test
    void cancelsBlockedBodyAndExpiresTrickleReadsWithoutAutomaticReplay() throws Exception {
        Settings deadline = new Settings("deadline");
        deadline.resources = "users";
        deadline.timeout = 1500;
        deadline.attempts = 3;
        fails(deadline, List.of(step("/v2/user", "{").put("mode", "trickle")), "request");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));
        Settings s = new Settings("cancel");
        s.resources = "users";
        program(s.name, List.of(user(USER).put("mode", "partial")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
            consumed(s.name, 1);
            assertRows(s.name, List.of());
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresChildAfterDiscoveryWithoutRefetchingTheAccountInventory() throws Exception {
        Settings s = new Settings("parent-boundary");
        s.resources = "accounts,tags";
        String id =
                saveBlocked(
                        s,
                        List.of(
                                accounts(ACCOUNT_A),
                                list(A, "tags", "\"saved\"").put("mode", "partial")));
        assertRows(s.name, List.of(expected("accounts", A, A, ACCOUNT_A)));
        program("parent-restored", List.of(list(A, "tags", "\"saved\"")));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("parent-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("accounts", A, A, ACCOUNT_A),
                        expected("tags", A, "saved", "\"saved\"")));
    }

    @Test
    void restoresSecondChildPageWithoutReadingFirstPageOrOtherAccountsAgain() throws Exception {
        Settings s = new Settings("page-boundary");
        s.resources = "subscribers";
        s.pageSize = 1;
        String second = "{\"id\":\"second\"}";
        String id =
                saveBlocked(
                        s,
                        List.of(
                                accounts(ACCOUNT_A),
                                page(A, "subscribers", 1, 1, 2, 2, RECORD),
                                page(A, "subscribers", 2, 1, 2, 2, second).put("mode", "partial")));
        assertRows(s.name, List.of(expected("subscribers", A, "shared-id", RECORD)));
        program("page-restored", List.of(page(A, "subscribers", 2, 1, 2, 2, second)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("page-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("subscribers", A, "shared-id", RECORD),
                        expected("subscribers", A, "second", second)));
    }

    @Test
    void rejectsChangedResourceScopeWhenRestoringAnActualSavepoint() throws Exception {
        Settings s = new Settings("scope-original");
        s.resources = "tags";
        String id =
                saveBlocked(
                        s,
                        List.of(
                                accounts(ACCOUNT_A),
                                list(A, "tags", "\"saved\"").put("mode", "partial")));
        s.resources = "webhooks";
        program("scope-changed", List.of());
        Container.ExecResult result = engine.restoreJob(s.file(), id, s.variables());
        assertNotEquals(0, result.getExitCode(), result.getStdout());
        assertTrue(
                (result.getStdout() + result.getStderr()).contains("read scope changed"),
                result.getStdout());
        consumed("scope-changed", 0);
        assertRows(s.name, List.of());
    }

    @Test
    void restoresTerminalSourceWithZeroRequestsAndNoRepeatedUserRow() throws Exception {
        Settings s = new Settings("terminal");
        s.resources = "users";
        s.config = "/drip-terminal.conf";
        program(s.name, List.of(user(USER)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    assertRows(
                                            s.name,
                                            List.of(
                                                    expected(
                                                            "users",
                                                            null,
                                                            "reader@example.test",
                                                            USER))));
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        program("terminal-restored", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, List.of(expected("users", null, "reader@example.test", USER)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void checksPackagedPartialChildPageRecoveryAndEmptyOrCancelledLifecycle() throws Exception {
        List<String> items = new ArrayList<>();
        for (int i = 0; i < 33; i++)
            items.add("{\"id\":\"id-" + i + "\",\"marker\":\"fixture-payload\"}");
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "reordered-array")) {
            List<String> replay = new ArrayList<>(items);
            if (mode.equals("changed-prefix"))
                replay.set(0, "{\"id\":\"id-0\",\"marker\":\"changed\"}");
            if (mode.equals("changed-suffix"))
                replay.set(32, "{\"id\":\"id-32\",\"marker\":\"changed\"}");
            if (mode.equals("reordered-array")) Collections.swap(replay, 0, 1);
            if (mode.equals("reordered-object"))
                replay.set(0, "{\"marker\":\"fixture-payload\",\"id\":\"id-0\"}");
            String name = "probe-" + mode;
            program(
                    name,
                    List.of(
                            accounts(ACCOUNT_A),
                            page(A, "subscribers", 1, 100, 1, 33, items.toArray(new String[0])),
                            page(A, "subscribers", 1, 100, 1, 33, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 3);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private void failsAfterPriorPage(Settings s, List<ObjectNode> steps, String reason)
            throws Exception {
        program(s.name, steps);
        Container.ExecResult result = run(s);
        final String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DripPeer.SECRET));
        consumed(s.name, steps.size());
    }

    private static JsonNode expected(String resource, String account, String id, String payload)
            throws IOException {
        ObjectNode result =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("account_id", account)
                        .put("record_id", id);
        result.set("payload", JSON.readTree(payload));
        return result;
    }

    private static ObjectNode step(String path, String response) {
        return JSON.createObjectNode().put("path", path).put("response", response);
    }

    private static ObjectNode accounts(String... rows) {
        return step("/v2/accounts", "{\"accounts\":[" + String.join(",", rows) + "]}");
    }

    private static ObjectNode user(String row) {
        return step("/v2/user", "{\"users\":[" + row + "]}");
    }

    private static ObjectNode list(String account, String family, String... rows) {
        return step(
                "/v2/" + account + "/" + family,
                "{\"" + family + "\":[" + String.join(",", rows) + "]}");
    }

    private static ObjectNode page(
            String account,
            String family,
            int page,
            Integer size,
            int pages,
            int total,
            String... rows) {
        String query = "page=" + page + (size == null ? "" : "&per_page=" + size);
        String meta =
                "{\"page\":"
                        + page
                        + ",\"count\":"
                        + rows.length
                        + ",\"total_pages\":"
                        + pages
                        + ",\"total_count\":"
                        + total
                        + "}";
        String payload =
                "{\"meta\":" + meta + ",\"" + family + "\":[" + String.join(",", rows) + "]}";
        return step("/v2/" + account + "/" + family, payload).put("query", query);
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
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
            assertTrue(parsed.path("payload").isTextual(), line);
            ObjectNode row = (ObjectNode) parsed;
            row.set("payload", JSON.readTree(parsed.path("payload").textValue()));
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
        return engine.executeJob(settings.file(), jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DripPeer.SECRET), "client secret leaked");
        String authorization =
                Base64.getEncoder()
                        .encodeToString(
                                (DripPeer.SECRET + ":").getBytes(StandardCharsets.US_ASCII));
        assertFalse(output.contains(authorization), "Basic credentials leaked");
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
                                DripPeer.PASSWORD,
                                "-keypass",
                                DripPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DripPeer.PASSWORD.toCharArray());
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
     * Passes source options as one structured argument for the real engine job.
     *
     * <p>Each scenario owns its response program and LocalFile destination.
     */
    private static final class Settings {
        final String name;
        String resources;
        String trust = DripIT.trust;
        String config = "/drip.conf";
        String override;
        Object value;
        int attempts = 1;
        int bytes = 16777216;
        int spacing = 0;
        int timeout = 60000;
        int pageSize = 100;
        int limit = 10000;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        String[] variables() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_name", "Drip")
                            .put("parallelism", 1)
                            .put("token", DripPeer.SECRET)
                            .put("endpoint", "https://" + DripPeer.HOST)
                            .put("result_table_name", "drip_rows")
                            .put("max_attempts", attempts)
                            .put("request_timeout_ms", timeout)
                            .put("max_response_bytes", bytes)
                            .put("min_request_interval_ms", spacing)
                            .put("page_size", pageSize)
                            .put("max_requests", limit);
            if (trust != null) source.put("trust_certificate", trust);
            if (resources != null) {
                ArrayNode selected = source.putArray("resources");
                for (String resource : resources.split(",")) selected.add(resource);
            }
            if (override != null) {
                if (value instanceof Integer) source.put(override, (Integer) value);
                else source.put(override, (String) value);
            }
            return new String[] {"api.output=" + name, "api.source=" + source};
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/drip-peer";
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
            container.withExtraHost(DripPeer.HOST, "127.0.0.1");
            container.withExtraHost("drip-trap.invalid", "127.0.0.1");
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
                stage(container, DripPeer.class);
                stage(container, DripRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Drip fixture", failure);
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
                    DripPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyAllConnectorJarToContainer(
                    server,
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
                    DripRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/drip-" + name;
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
