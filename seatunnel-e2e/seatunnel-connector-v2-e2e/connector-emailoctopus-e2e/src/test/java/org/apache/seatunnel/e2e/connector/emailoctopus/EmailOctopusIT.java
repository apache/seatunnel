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
package org.apache.seatunnel.e2e.connector.emailoctopus;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.emailoctopus.EmailOctopusRecoveryProbe;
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
 * Verifies native query-key collection reads, response shapes and page recovery through the Java 11
 * Zeta engine.
 *
 * <p>Independent TLS fixtures verify query authentication, checked one-based page traversal and
 * fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EmailOctopusIT extends TestSuiteBase {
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
        trust = identity("trusted", EmailOctopusPeer.HOST);
        wrongTrust = identity("untrusted", EmailOctopusPeer.HOST);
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
    void readsBothOriginalCollectionsWithCompleteCampaignBodiesAndListExtensions()
            throws Exception {
        Settings s = new Settings("both");
        s.resources = null;
        String campaign =
                "{\"id\":\"campaign+/=\",\"status\":\"SENT\",\"content\":{\"html\":\"<b>fixture</b>\",\"plain_text\":\"fixture\"},\"to\":[\"list\"],\"from\":{\"email_address\":\"from@example.invalid\"}"
                        + EXTRA
                        + "}";
        String list =
                "{\"id\":\"list\",\"name\":\"List\",\"double_opt_in\":true,\"fields\":[{\"tag\":\"EmailAddress\",\"type\":\"TEXT\",\"fallback\":null}],\"counts\":{\"subscribed\":9223372036854775807},\"tags\":[\"extension\"]}";
        program(
                s.name,
                List.of(
                        page("campaigns", 1, 50, null, campaign),
                        page("lists", 1, 50, null, list)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("campaigns", campaign), expected("lists", list)));
    }

    @Test
    void followsCheckedNativeNextThroughShortAndEmptyPagesUntilExplicitNull() throws Exception {
        Settings s = new Settings("short-empty");
        String a = record("a"), b = record("b");
        program(
                s.name,
                List.of(
                        page("campaigns", 1, 50, 2, a),
                        page("campaigns", 2, 50, 3),
                        page("campaigns", 3, 50, null, b)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("campaigns", a), expected("campaigns", b)));
        Settings empty = new Settings("empty");
        program(empty.name, List.of(page("campaigns", 1, 50, null)));
        success(run(empty));
        consumed(empty.name, 1);
        assertRows(empty.name, List.of());
    }

    @Test
    void acceptsTheExactHundredRowLimitAndStopsOnExplicitNullEvenForAFullPage() throws Exception {
        Settings s = new Settings("hundred");
        s.page = 100;
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            String row = record("r-" + i);
            rows.add(row);
            wanted.add(expected("campaigns", row));
        }
        program(s.name, List.of(page("campaigns", 1, 100, null, rows.toArray(new String[0]))));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, wanted);
        Settings limit = new Settings("limit-over");
        limit.page = 101;
        fails(limit, List.of(), "page_size");
        Settings server = new Settings("server-over");
        server.page = 1;
        fails(
                server,
                List.of(page("campaigns", 1, 1, null, record("a"), record("b"))),
                "response exceeds page_size");
        Settings budget = new Settings("page-budget");
        budget.pages = 1;
        fails(budget, List.of(page("campaigns", 1, 50, 2)), "max_pages_per_resource");
    }

    @Test
    void rejectsChangedOrAmbiguousContinuationBeforePublishingAnyPrefix() throws Exception {
        String valid = next("campaigns", 2, 50);
        List<String> bad =
                List.of(
                        valid.replace("emailoctopus.com", "emailoctopus-trap.invalid"),
                        valid.replace("https:", "http:"),
                        valid.replace("/campaigns?", "/lists?"),
                        valid.replace("page=2", "page=1"),
                        valid.replace("page=2", "page=3"),
                        valid.replace("limit=50", "limit=100"),
                        valid.replace("api_key=", "other_key="),
                        valid + "&page=2",
                        valid + "&extra=1",
                        valid + "#fragment",
                        valid.replace("https://", "https://user@"),
                        valid.replace("emailoctopus.com/", "emailoctopus.com:444/"),
                        valid.replace("api_key=", "api_key=wrong"),
                        "/api/1.6/campaigns?%ZZ=bad");
        int i = 0;
        for (String link : bad) {
            Settings s = new Settings("bad-next-" + i++);
            ObjectNode step = page("campaigns", 1, 50, null, record("valid"));
            ObjectNode response = (ObjectNode) JSON.readTree(step.path("response").asText());
            ((ObjectNode) response.path("paging")).put("next", link);
            step.put("response", response.toString());
            fails(s, List.of(step), "pagination");
        }
    }

    @Test
    void rejectsMalformedEnvelopesAndRequiredIdentitiesAtomically() throws Exception {
        for (String raw :
                List.of(
                        "[]",
                        "{}",
                        "{\"data\":null,\"paging\":{\"next\":null}}",
                        "{\"data\":[],\"paging\":{}}",
                        "{\"data\":[],\"paging\":{\"next\":1}}",
                        "{\"code\":\"API_KEY_INVALID\",\"message\":\"private-provider-message\"}"))
            fails(
                    new Settings("shape-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("campaigns", 1, 50, null).put("response", raw)),
                    "EmailOctopus");
        for (String raw :
                List.of(
                        "{}",
                        "{\"id\":null}",
                        "{\"id\":\" \"}",
                        "{\"id\":1}",
                        "null",
                        "{\"id\":\"" + "x".repeat(4097) + "\"}"))
            fails(
                    new Settings("id-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("campaigns", 1, 50, null, record("valid"), raw)),
                    "invalid native id");
    }

    @Test
    void validatesAccountResourceAndFiniteBudgetsBeforeAnyRequest() throws Exception {
        for (String key :
                List.of(
                        "page_size",
                        "max_pages_per_resource",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms",
                        "max_retry_delay_ms")) {
            Settings s = new Settings("bad-" + key);
            s.override = key;
            s.overrideValue = 0;
            fails(s, List.of(), key);
        }
        for (String resources : List.of("contacts", "lists,lists")) {
            Settings s = new Settings("resource-" + resources.length());
            s.resources = resources;
            fails(s, List.of(), "resources");
        }
        Settings key = new Settings("empty-key");
        key.override = "api_key";
        key.overrideValue = "";
        fails(key, List.of(), "api_key");
    }

    @Test
    void retriesOnlyFiniteTransientGetsAndNeverLeaksNativeQueryKeysOrErrorBodies()
            throws Exception {
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("retry-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            page("campaigns", 1, 50, null)
                                    .put("status", status)
                                    .put("Retry-After", "1"),
                            page("campaigns", 1, 50, null)));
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
                            page("campaigns", 1, 50, null)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        fails(
                new Settings("redirect"),
                List.of(page("campaigns", 1, 50, null).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
        Settings huge = new Settings("retry-over");
        huge.retries = 2;
        fails(
                huge,
                List.of(
                        page("campaigns", 1, 50, null)
                                .put("status", 429)
                                .put("Retry-After", "99999")),
                "retry delay exceeds");
        Settings disconnected = new Settings("disconnect");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(
                        page("campaigns", 1, 50, null).put("mode", "disconnect"),
                        page("campaigns", 1, 50, null)));
        success(run(disconnected));
        consumed(disconnected.name, 2);
    }

    @Test
    void enforcesExactWireDecodedParserAndMediaBoundsWithoutReplayingInvalidSuccess()
            throws Exception {
        String empty = page("campaigns", 1, 50, null).path("response").asText();
        String exact = empty + " ".repeat(1024 - empty.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("exact-" + mode);
            s.bytes = 1024;
            program(
                    s.name,
                    List.of(
                            page("campaigns", 1, 50, null)
                                    .put("response", exact)
                                    .put("mode", mode)));
            success(run(s));
            consumed(s.name, 1);
            Settings over = new Settings("over-" + mode);
            over.bytes = 1024;
            over.retries = 2;
            fails(
                    over,
                    List.of(
                            page("campaigns", 1, 50, null)
                                    .put("response", exact + " ")
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings s = new Settings("wire-" + chunked);
            s.bytes = 1024;
            s.retries = 2;
            fails(
                    s,
                    List.of(
                            page("campaigns", 1, 50, null)
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("gzip-" + mode);
            s.retries = 2;
            fails(s, List.of(page("campaigns", 1, 50, null).put("mode", mode)), "EmailOctopus");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    new Settings("mime-" + mime.length()),
                    List.of(page("campaigns", 1, 50, null).put("mime", mime)),
                    "EmailOctopus");
        fails(
                new Settings("utf8"),
                List.of(
                        page("campaigns", 1, 50, null)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw :
                List.of("{\"data\":[],\"data\":[],\"paging\":{\"next\":null}}", empty + " {}"))
            fails(
                    new Settings("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("campaigns", 1, 50, null).put("response", raw)),
                    "JSON");
        fails(
                new Settings("depth"),
                List.of(
                        page(
                                "campaigns",
                                1,
                                50,
                                null,
                                "{\"id\":\"nested\",\"extra\":"
                                        + "[".repeat(95)
                                        + "0"
                                        + "]".repeat(95)
                                        + "}")),
                "JSON");
    }

    @Test
    void retainsTlsVerificationAndClosesAnActiveResponseBeforeCancellationCleanup()
            throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        Settings s = new Settings("cancel");
        program(s.name, List.of(page("campaigns", 1, 50, null).put("mode", "trickle")));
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
        consumed(s.name, 1);
        assertRows(s.name, List.of());
    }

    @Test
    void enforcesTotalDeadlinesForDelayedHeadersAndTricklingBodies() throws Exception {
        Settings headers = new Settings("header-deadline");
        headers.timeout = 1000;
        headers.operation = 1000;
        fails(headers, List.of(page("campaigns", 1, 50, null).put("delay_ms", 2500)), "deadline");
        Settings body = new Settings("body-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(body, List.of(page("campaigns", 1, 50, null).put("mode", "trickle")), "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnected"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void restoresCommittedPagesWithoutReplayingTheirOutput() throws Exception {
        Settings s = new Settings("page-savepoint");
        String a = record("a"), b = record("b");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("campaigns", 1, 50, 2, a),
                                page("campaigns", 2, 50, null, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected("campaigns", a)));
        program("page-restored", List.of(page("campaigns", 2, 50, null, b)));
        success(engine.executeSettings(s, id, true));
        consumed("page-restored", 1);
        assertRows(s.name, List.of(expected("campaigns", a), expected("campaigns", b)));
    }

    @Test
    void restoresThePendingResourceWithoutReplayingCompletedCampaigns() throws Exception {
        Settings s = new Settings("resource-savepoint");
        s.resources = "campaigns,lists";
        String a = record("a"), b = record("b");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("campaigns", 1, 50, null, a),
                                page("lists", 1, 50, null, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected("campaigns", a)));
        program("resource-restored", List.of(page("lists", 1, 50, null, b)));
        success(engine.executeSettings(s, id, true));
        consumed("resource-restored", 1);
        assertRows(s.name, List.of(expected("campaigns", a), expected("lists", b)));
    }

    @Test
    void checksPartialPageReplayFullEnvelopeChangesAndZeroWorkWithoutCredentialState()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "changed-pagination")) {
            List<String> rows = new ArrayList<>();
            for (int i = 1; i <= 33; i++) rows.add(record("record-" + i));
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-prefix"))
                replay.set(0, replay.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                replay.set(32, replay.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 1; i <= 33; i++)
                    replay.set(
                            i - 1,
                            "{\"marker\":\"synthetic-response-record\",\"id\":\"record-"
                                    + i
                                    + "\"}");
            boolean reject = mode.startsWith("changed-");
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    page("campaigns", 1, 50, 2, rows.toArray(new String[0])),
                                    page(
                                            "campaigns",
                                            1,
                                            50,
                                            mode.equals("changed-pagination") ? null : 2,
                                            replay.toArray(new String[0]))));
            if (!reject) steps.add(page("campaigns", 2, 50, null));
            program("probe-" + mode, steps);
            success(engine.probe(mode));
            consumed("probe-" + mode, reject ? 2 : 3);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    @Test
    void restoresATerminalSavepointWithoutAnyRequestOrDuplicateRows() throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/emailoctopus-terminal.conf";
        String row = record("terminal");
        program(s.name, List.of(page("campaigns", 1, 50, null, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, List.of(expected("campaigns", row))));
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
            assertRows(s.name, List.of(expected("campaigns", row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    private static String record(String id) {
        return "{\"id\":"
                + JSON.getNodeFactory().textNode(id)
                + ",\"marker\":\"synthetic-response-record\"}";
    }

    private static JsonNode expected(String resource, String raw) throws IOException {
        JsonNode record = JSON.readTree(raw);
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("id", record.path("id").asText());
        row.set("record", record);
        return row;
    }

    private static String next(String resource, int page, int limit) {
        return "https://"
                + EmailOctopusPeer.HOST
                + "/api/1.6/"
                + resource
                + "?api_key="
                + URLEncoder.encode(EmailOctopusPeer.SECRET, StandardCharsets.UTF_8)
                + "&limit="
                + limit
                + "&page="
                + page;
    }

    private static ObjectNode page(
            String resource, int page, int limit, Integer nextPage, String... rows) {
        ObjectNode response = JSON.createObjectNode();
        ArrayNode data = response.putArray("data");
        for (String raw : rows) {
            try {
                data.add(JSON.readTree(raw));
            } catch (IOException invalid) {
                throw new IllegalArgumentException("invalid independent fixture", invalid);
            }
        }
        ObjectNode paging = response.putObject("paging").putNull("previous");
        if (nextPage == null) paging.putNull("next");
        else paging.put("next", next(resource, nextPage, limit));
        ObjectNode step =
                JSON.createObjectNode()
                        .put("path", "/api/1.6/" + resource)
                        .put("response", response.toString());
        step.putObject("query")
                .put("api_key", EmailOctopusPeer.SECRET)
                .put("limit", Integer.toString(limit))
                .put("page", Integer.toString(page));
        return step;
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
        assertFalse(output.contains(EmailOctopusPeer.SECRET), "native API key leaked");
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
                                EmailOctopusPeer.PASSWORD,
                                "-keypass",
                                EmailOctopusPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EmailOctopusPeer.PASSWORD.toCharArray());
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
     * Supplies native collections and bounded request options through engine configuration.
     *
     * <p>Synthetic API keys are encoded in the runtime HOCON job, not passed in the command.
     */
    private static final class Settings {
        final String name;
        String trust = EmailOctopusIT.trust,
                config = "/emailoctopus.conf",
                resources = "campaigns",
                override;
        Object overrideValue;
        int page = 50,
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
                            .put("plugin_output", "emailoctopus_rows")
                            .put("api_key", EmailOctopusPeer.SECRET)
                            .put("tls_trust_certificate", trust)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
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
        private static final String PEER = "/tmp/emailoctopus-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        private Container.ExecResult executeSettings(
                Settings settings, String jobId, boolean restore)
                throws IOException, InterruptedException {
            // Materialize the typed job before plugin discovery, then keep the standard
            // E2E entry point (including its thread cleanup checks).
            Path template = ContainerUtil.getResourcesFile(settings.config).toPath();
            String document = Files.readString(template);
            String sourceMarker = "EmailOctopus { parallelism = 1 }";
            if (!document.contains(sourceMarker)) {
                throw new IOException("Missing EmailOctopus source in the fixture template");
            }
            document = document.replace(sourceMarker, "EmailOctopus " + settings.source());
            Path config = Files.createTempFile(template.getParent(), "emailoctopus-job-", ".conf");
            try {
                Files.writeString(config, document);
                String file = "/" + config.getFileName();
                String output = "api.output=" + settings.name;
                return restore ? restoreJob(file, jobId, output) : executeJob(file, jobId, output);
            } finally {
                Files.deleteIfExists(config);
            }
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
            container.withExtraHost(EmailOctopusPeer.HOST, "127.0.0.1");
            container.withExtraHost("emailoctopus-trap.invalid", "127.0.0.1");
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
                stage(container, EmailOctopusPeer.class);
                stage(container, EmailOctopusRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java EmailOctopus fixture", failure);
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
                    EmailOctopusPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/emailoctopus.conf",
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
                    EmailOctopusRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/emailoctopus-" + name;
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
