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
package org.apache.seatunnel.e2e.connector.deputy;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.deputy.DeputyRecoveryProbe;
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
 * Verifies all native Deputy resources through the real Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures exercise read-only QUERY keysets, scoped personal views and precise
 * partial-page recovery without contacting a customer deployment.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DeputyIT extends TestSuiteBase {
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
        trust = identity("trusted", DeputyPeer.HOST);
        wrongTrust = identity("untrusted", DeputyPeer.HOST);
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
            ",\"nullable\":null,\"label\":\"数据\",\"nested\":{\"rows\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900";
    private static final String ALL =
            "locations,employees,award_lists,departments,timesheets,tasks,news_feed,addresses,categories,comments,company_periods,employee_agreements,employee";

    @Test
    void coversAllThirteenNativeResourcesWithoutConflatingTheTwoEmployeeViews() throws Exception {
        Settings s = new Settings("all-native");
        s.resources = ALL;
        List<ObjectNode> steps = new ArrayList<>();
        List<JsonNode> rows = new ArrayList<>();
        for (String resource : ALL.split(",")) {
            String row =
                    resource.equals("award_lists")
                            ? award("native+/= 数据", EXTRA)
                            : record(5, EXTRA);
            steps.add(request(resource, null, s.page, row));
            if (query(resource)) steps.add(request(resource, 5L, s.page));
            rows.add(expected(resource, row));
        }
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 21);
        assertRows(s.name, rows);
    }

    @Test
    void retainsZeroAndBeyondDoublePrecisionIdsAndContinuesPositiveShortQueryPages()
            throws Exception {
        Settings s = new Settings("exact-keysets");
        s.resources = "locations";
        s.page = 2;
        String zero = record(0, EXTRA),
                large = record(9007199254740993L, EXTRA),
                maximum = record(Long.MAX_VALUE, EXTRA);
        program(
                s.name,
                List.of(
                        request("locations", null, 2, zero),
                        request("locations", 0L, 2, large),
                        request("locations", 9007199254740993L, 2, maximum),
                        request("locations", Long.MAX_VALUE, 2)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(
                s.name,
                List.of(
                        expected("locations", zero),
                        expected("locations", large),
                        expected("locations", maximum)));
    }

    @Test
    void acceptsNativeSingletonAndEmptyCuratedViewsWithoutInventingPagination() throws Exception {
        Settings s = new Settings("curated-shapes");
        s.resources = "employees,award_lists,timesheets,tasks,news_feed";
        s.page = 1;
        String employee = record(2, EXTRA),
                earlier = record(1, EXTRA),
                code = award("A 001", EXTRA),
                task = record(3, EXTRA);
        ObjectNode singleton = request("award_lists", null, 1);
        singleton.put("response", code);
        ObjectNode taskObject = request("tasks", null, 1);
        taskObject.put("response", task);
        program(
                s.name,
                List.of(
                        request("employees", null, 1, employee, earlier),
                        singleton,
                        request("timesheets", null, 1),
                        taskObject,
                        request("news_feed", null, 1)));
        success(run(s));
        consumed(s.name, 5);
        assertRows(
                s.name,
                List.of(
                        expected("employees", employee),
                        expected("employees", earlier),
                        expected("award_lists", code),
                        expected("tasks", task)));
    }

    @Test
    void failsSaturatedCuratedViewsBeforePublishingAnUnverifiableFiveHundredRecordPrefix()
            throws Exception {
        Settings s = new Settings("curated-cap");
        String[] rows = new String[500];
        for (int i = 0; i < rows.length; i++) rows[i] = record(i, "");
        fails(s, List.of(request("employees", null, 500, rows)), "500");
    }

    @Test
    void rejectsMalformedIdsErrorEnvelopesAndDuplicateRecordsBeforePublication() throws Exception {
        String[] invalid = {
            "null",
            "{\"data\":[]}",
            "[null]",
            "[{\"Id\":-1}]",
            "[{\"Id\":1.0}]",
            "[{\"Id\":\"1\"}]",
            "[{\"Id\":9223372036854775808}]",
            "[{\"Id\":1,\"error\":\"private-provider-message\"}]",
            "[{\"Id\":1},{\"Id\":1}]"
        };
        for (int i = 0; i < invalid.length; i++)
            fails(
                    new Settings("invalid-id-" + i),
                    List.of(rawGet("employees", invalid[i])),
                    "Deputy");
        Settings awards = new Settings("invalid-award");
        awards.resources = "award_lists";
        fails(awards, List.of(rawGet("award_lists", "[{\"AwardCode\":1}]")), "invalid AwardCode");
        Settings limit = new Settings("query-over-limit");
        limit.resources = "locations";
        limit.page = 1;
        fails(
                limit,
                List.of(request("locations", null, 1, record(1, ""), record(2, ""))),
                "Deputy");
        Settings order = new Settings("unordered-query");
        order.resources = "locations";
        fails(
                order,
                List.of(request("locations", null, 500, record(2, ""), record(1, ""))),
                "Deputy");
    }

    @Test
    void validatesDuplicateFieldsTrailingJsonUtf8AndCompressedIntegrityBeforeRowsEscape()
            throws Exception {
        String row = record(1, EXTRA);
        for (String raw : List.of("[{\"Id\":1,\"Id\":2}]", "[" + row + "] []", "[" + row + ",]"))
            fails(
                    new Settings("bad-json-" + jobId()),
                    List.of(rawGet("employees", raw)),
                    "invalid JSON response");
        fails(
                new Settings("bad-utf8"),
                List.of(
                        rawGet("employees", "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '[', '"', (byte) 0xc3, '(', '"', ']'
                                                        }))),
                "invalid UTF-8 response");
        for (String mode : List.of("bad_gzip", "truncated_gzip"))
            fails(
                    new Settings(mode),
                    List.of(request("employees", null, 500, row).put("mode", mode)),
                    mode.equals("bad_gzip") ? "invalid gzip response" : "HTTPS");
        fails(
                new Settings("bad-mime"),
                List.of(request("employees", null, 500, row).put("mime", "text/html")),
                "media type");
    }

    @Test
    void rejectsExcessiveJsonDepthAndTokenWorkBeforeConstructingNativeRows() throws Exception {
        String deep = "[{\"Id\":1,\"nested\":" + "[".repeat(100) + "null" + "]".repeat(100) + "}]";
        fails(
                new Settings("json-depth"),
                List.of(rawGet("employees", deep)),
                "invalid JSON response");
        String manyTokens = "[{\"Id\":1,\"nested\":[" + "null,".repeat(750000) + "null]}]";
        fails(
                new Settings("json-tokens"),
                List.of(rawGet("employees", manyTokens)),
                "JSON token limit exceeded");
        fails(
                new Settings("gzip-tail"),
                List.of(request("employees", null, 500, record(1, EXTRA)).put("mode", "gzip_tail")),
                "unexpected bytes after gzip response");
    }

    @Test
    void appliesIndependentDecodedAndWireBudgetsToGzipResponses() throws Exception {
        Settings success = new Settings("gzip-ok");
        String row = record(1, EXTRA);
        program(success.name, List.of(request("employees", null, 500, row).put("mode", "gzip")));
        success(run(success));
        consumed(success.name, 1);
        assertRows(success.name, List.of(expected("employees", row)));
        Settings decoded = new Settings("decoded-budget");
        decoded.bytes = 1024;
        fails(
                decoded,
                List.of(
                        request(
                                        "employees",
                                        null,
                                        500,
                                        record(1, ",\"padding\":\"" + "x".repeat(1500) + "\""))
                                .put("mode", "gzip")),
                "decoded response exceeds max_response_bytes");
        Settings wire = new Settings("wire-budget");
        wire.bytes = 1024;
        String prefix = "[{\"Id\":1,\"padding\":\"", suffix = "\"}]";
        String response = prefix + "x".repeat(1020 - prefix.length() - suffix.length()) + suffix;
        fails(
                wire,
                List.of(rawGet("employees", response).put("mode", "stored_gzip")),
                "wire response exceeds max_response_bytes");
    }

    @Test
    void retriesReadOnlyQueriesAndCuratedGetsWithBoundedServerTiming() throws Exception {
        for (boolean post : List.of(false, true)) {
            Settings s = new Settings("retry-" + post);
            s.resources = post ? "locations" : "employees";
            s.retries = 1;
            String row = record(1, EXTRA);
            ObjectNode limited =
                    request(s.resources, null, 500).put("status", 429).put("Retry-After", "1");
            List<ObjectNode> script = new ArrayList<>();
            script.add(limited);
            script.add(request(s.resources, null, 500, row));
            if (post) script.add(request(s.resources, 1L, 500));
            program(s.name, script);
            success(run(s));
            consumed(s.name, script.size());
            delayAtLeast(s.name, 900);
            assertRows(s.name, List.of(expected(s.resources, row)));
        }
        Settings date = new Settings("retry-date");
        date.retries = 1;
        program(
                date.name,
                List.of(
                        request("employees", null, 500)
                                .put("status", 503)
                                .put("retry_after_date_seconds", 3),
                        request("employees", null, 500, record(1, ""))));
        success(run(date));
        consumed(date.name, 2);
        delayAtLeast(date.name, 1500);
        assertRows(date.name, List.of(expected("employees", record(1, ""))));
        Settings exhausted = new Settings("retry-exhausted");
        exhausted.retries = 1;
        fails(
                exhausted,
                List.of(
                        request("employees", null, 500).put("status", 500),
                        request("employees", null, 500).put("status", 500)),
                "after 2 attempts");
        Settings bounded = new Settings("retry-budget");
        bounded.retries = 1;
        bounded.delay = 250;
        fails(
                bounded,
                List.of(request("employees", null, 500).put("status", 429).put("Retry-After", "1")),
                "max_retry_delay_ms");
    }

    @Test
    void rejectsPermanentPermissionsRedirectsAndUntrustedTlsWithoutForwardingTheToken()
            throws Exception {
        for (int status : List.of(401, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(rawGet("employees", "private-provider-message").put("status", status)),
                    "HTTP " + status);
        }
        fails(
                new Settings("redirect"),
                List.of(rawGet("employees", "").put("mode", "redirect").put("status", 302)),
                "HTTP 302");
        Settings bad = new Settings("bad-trust");
        bad.trust = wrongTrust;
        fails(bad, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings name = new Settings("bad-name");
        name.trust = wrongNameTrust;
        fails(name, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
    }

    @Test
    void stopsContinuouslyReadableBodiesAtTheirWholeOperationDeadline() throws Exception {
        Settings s = new Settings("trickle");
        s.request = 1500;
        s.operation = 1500;
        fails(s, List.of(rawGet("employees", "[").put("mode", "trickle")), "deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0)),
                end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(end - start < 10000, "continuous bytes cannot extend the read deadline");
    }

    @Test
    void cancelsAnUnfinishedCuratedReadWithoutPublishingAnyPartialRecord() throws Exception {
        Settings s = new Settings("cancel");
        program(
                s.name,
                List.of(request("employees", null, 500, record(1, EXTRA)).put("mode", "partial")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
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
    void restoresTheExclusiveQueryCursorAfterACommittedPageWithoutRefetchingItsPrefix()
            throws Exception {
        Settings s = new Settings("cursor-savepoint");
        s.resources = "locations";
        String a = record(9007199254740993L, EXTRA), b = record(9007199254740994L, EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                request("locations", null, 500, a),
                                request("locations", 9007199254740993L, 500, b)
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(expected("locations", a)));
        program(
                "cursor-restored",
                List.of(
                        request("locations", 9007199254740993L, 500, b),
                        request("locations", 9007199254740994L, 500)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("cursor-restored", 2);
        assertRows(s.name, List.of(expected("locations", a), expected("locations", b)));
    }

    @Test
    void restoresTheNextCuratedResourceWithoutReissuingItsCommittedPredecessor() throws Exception {
        Settings s = new Settings("resource-savepoint");
        s.resources = "employees,award_lists";
        String employee = record(1, EXTRA), code = award("A+/=数据", EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                request("employees", null, 500, employee),
                                request("award_lists", null, 500, code).put("mode", "partial")));
        assertRows(s.name, List.of(expected("employees", employee)));
        program("resource-restored", List.of(request("award_lists", null, 500, code)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("resource-restored", 1);
        assertRows(s.name, List.of(expected("employees", employee), expected("award_lists", code)));
    }

    @Test
    void restoresATerminalSavepointWithZeroAuthenticatedTrafficOrDuplicateRecords()
            throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/deputy-terminal.conf";
        String row = record(1, EXTRA);
        program(s.name, List.of(request("employees", null, 500, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, List.of(expected("employees", row))));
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
            assertRows(s.name, List.of(expected("employees", row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesPackagedExact32Of33DigestReplayScopeCopiesAndBudgetExhaustion() throws Exception {
        for (String mode :
                List.of("resume", "changed-prefix", "changed-suffix", "budget", "zero")) {
            List<ObjectNode> script = new ArrayList<>();
            if (!mode.equals("zero")) {
                String[] before = new String[33], after = new String[33];
                for (int i = 0; i < 33; i++) {
                    before[i] = record(i, ",\"marker\":\"synthetic-response-record\"");
                    after[i] = before[i];
                }
                if (mode.startsWith("changed-")) {
                    int index = mode.endsWith("prefix") ? 0 : 32;
                    after[index] = after[index].replace("synthetic-response-record", "changed");
                }
                if (mode.equals("budget")) script.add(request("locations", null, 500, before));
                else {
                    script.add(request("employees", null, 500, before));
                    script.add(request("employees", null, 500, after));
                }
            }
            program("probe-" + mode, script);
            success(engine.probe(mode));
            consumed("probe-" + mode, script.size());
        }
    }

    private static String record(long id, String extra) {
        return "{\"Id\":" + id + extra + "}";
    }

    private static String award(String code, String extra) {
        return "{\"AwardCode\":" + JSON.getNodeFactory().textNode(code) + extra + "}";
    }

    private static JsonNode expected(String resource, String body) throws IOException {
        JsonNode raw = JSON.readTree(body);
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put(
                                "id",
                                raw.path(resource.equals("award_lists") ? "AwardCode" : "Id")
                                        .asText());
        row.set("record", raw);
        return row;
    }

    private static boolean query(String resource) {
        return List.of(
                        "locations",
                        "departments",
                        "addresses",
                        "categories",
                        "comments",
                        "company_periods",
                        "employee_agreements",
                        "employee")
                .contains(resource);
    }

    private static String path(String resource) {
        switch (resource) {
            case "locations":
                return "/api/v1/resource/Company/QUERY";
            case "departments":
                return "/api/v1/resource/OperationalUnit/QUERY";
            case "addresses":
                return "/api/v1/resource/Address/QUERY";
            case "categories":
                return "/api/v1/resource/Category/QUERY";
            case "comments":
                return "/api/v1/resource/Comment/QUERY";
            case "company_periods":
                return "/api/v1/resource/CompanyPeriod/QUERY";
            case "employee_agreements":
                return "/api/v1/resource/EmployeeAgreement/QUERY";
            case "employee":
                return "/api/v1/resource/Employee/QUERY";
            case "employees":
                return "/api/v1/supervise/employee";
            case "award_lists":
                return "/api/v1/payroll/listAwardsLibrary";
            case "timesheets":
                return "/api/v1/my/timesheets";
            case "tasks":
                return "/api/v1/my/tasks";
            case "news_feed":
                return "/api/v1/my/memo";
            default:
                throw new IllegalArgumentException("unknown fixture resource");
        }
    }

    private static ObjectNode rawGet(String resource, String response) {
        return JSON.createObjectNode().put("path", path(resource)).put("response", response);
    }

    private static ObjectNode request(String resource, Long after, int max, String... rows) {
        ObjectNode step = rawGet(resource, "[" + String.join(",", rows) + "]");
        if (query(resource)) {
            step.put("method", "POST");
            ObjectNode body = step.putObject("body").put("max", max);
            body.putObject("sort").put("Id", "asc");
            if (after != null)
                body.putObject("search")
                        .putObject("s1")
                        .put("field", "Id")
                        .put("data", after)
                        .put("type", "gt");
        }
        return step;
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
        return engine.executeJob(settings.file(), jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DeputyPeer.SECRET), "client secret leaked");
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
                                DeputyPeer.PASSWORD,
                                "-keypass",
                                DeputyPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DeputyPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return Base64.getEncoder().encodeToString(keys.getCertificate("api").getEncoded());
    }

    /**
     * Supplies an exact tenant origin and complete source object to the owned engine.
     *
     * <p>Synthetic bearer and certificate values are argv arguments rather than shell text.
     */
    private static final class Settings {
        final String name;
        String trust = DeputyIT.trust, config = "/deputy.conf", resources = "employees";
        int page = 500,
                pages = 100,
                bytes = 16777216,
                request = 60000,
                operation = 120000,
                retries = 0,
                delay = 60000;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        String[] variables() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_name", "Deputy")
                            .put("result_table_name", "deputy_rows")
                            .put("parallelism", 1)
                            .put("base_url", "https://" + DeputyPeer.HOST)
                            .put("token", DeputyPeer.SECRET)
                            .put("tls_trust_certificate", trust)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", 10000)
                            .put("request_timeout_ms", request)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", delay);
            ArrayNode selected = source.putArray("resources");
            for (String resource : resources.split(",")) selected.add(resource);
            return new String[] {"api.source=" + source, "api.output=" + name};
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/deputy-peer";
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
            container.withExtraHost(DeputyPeer.HOST, "127.0.0.1");
            container.withExtraHost("deputy-trap.invalid", "127.0.0.1");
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
                stage(container, DeputyPeer.class);
                stage(container, DeputyRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Deputy fixture", failure);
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
                    DeputyPeer.class.getName(),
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
                    DeputyRecoveryProbe.class.getName(),
                    trust,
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
            String path = "/tmp/seatunnel_mnt/deputy-" + name;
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
