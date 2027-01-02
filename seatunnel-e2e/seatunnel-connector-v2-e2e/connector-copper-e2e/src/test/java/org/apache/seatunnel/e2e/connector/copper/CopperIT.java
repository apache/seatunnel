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
package org.apache.seatunnel.e2e.connector.copper;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.copper.CopperRecoveryProbe;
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
 * Verifies native Copper reads through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures validate POST request bodies, pagination, creation-time windows, and
 * checkpoint-safe offsets with an end-to-end sink.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CopperIT extends TestSuiteBase {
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
        trust = identity("trusted", CopperPeer.HOST);
        wrongTrust = identity("untrusted", CopperPeer.HOST);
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

    private static final long FIRST = 1_704_067_200L;
    private static final long LAST = FIRST + 15;
    private static final String PRECISE =
            ",\"unknown\":null,\"nested\":{\"amount\":123456789012345678.12345678900,"
                    + "\"big\":9223372036854775808,\"details\":[null,true,{\"name\":\"\u6570\u636e\"}]}";

    @Test
    void exportsAllFourNativeSearchesWithExactBodyCredentialsAndData() throws Exception {
        Map<String, String> attributes =
                Map.of(
                        "people", ",\"name\":\"Ada\",\"company_id\":null,\"emails\":[]",
                        "projects",
                                ",\"name\":\"Delivery\",\"status_id\":1,\"related_resource\":null",
                        "companies", ",\"name\":\"Sample Co\",\"websites\":[],\"address\":null",
                        "opportunities",
                                ",\"name\":\"Opportunity\",\"monetary_unit\":\"USD\","
                                        + "\"monetary_value\":9007199254740993.37,\"date_modified\":1704067299");
        for (Map.Entry<String, String> operation : attributes.entrySet()) {
            String resource = operation.getKey();
            Settings s = new Settings("native-" + resource, resource);
            String record = row(Long.MAX_VALUE - 1, FIRST + 1, operation.getValue() + PRECISE);
            assertSearch(s, List.of(step(s, 1, record)), record);
        }
    }

    @Test
    void readsFullPagesRegardlessOfHeaderDriftAndStopsOnlyAtShortOrEmpty() throws Exception {
        Settings s = new Settings("drift", "people");
        s.size = 2;
        String a = row(300, FIRST, ""), b = row(10, FIRST, "");
        String c = row(602, FIRST, ""), d = row(21, LAST, PRECISE);
        assertSearch(
                s,
                List.of(
                        step(s, 1, a, b).put("X-PW-TOTAL", "1"),
                        step(s, 2, c, d).put("X-PW-TOTAL", "400"),
                        step(s, 3).put("X-PW-TOTAL", "800")),
                a,
                b,
                c,
                d);

        Settings terminal = new Settings("short", "projects");
        terminal.size = 2;
        assertSearch(terminal, List.of(step(terminal, 1, a).put("X-PW-TOTAL", "200000")), a);
        Settings absent = new Settings("absent-total", "companies");
        absent.size = 1;
        assertSearch(absent, List.of(step(absent, 1, a), step(absent, 2)), a);
    }

    @Test
    void partitionsTheCapBeforePublishingAndKeepsBothInclusiveSeconds() throws Exception {
        Settings s = new Settings("partition", "opportunities");
        s.size = 2;
        s.minimum = FIRST;
        s.maximum = FIRST + 3;
        String a = row(1, FIRST + 1, PRECISE);
        String b = row(2, FIRST + 2, ",\"unknown\":true");
        String c = row(3, FIRST + 3, "");
        assertSearch(
                s,
                List.of(
                        step(s, 1, a, b).put("X-PW-TOTAL", "100000"),
                        step(s, FIRST, FIRST + 1, 1, a),
                        step(s, FIRST + 2, FIRST + 3, 1, b, c),
                        step(s, FIRST + 2, FIRST + 3, 2)),
                a,
                b,
                c);
    }

    @Test
    void allowsASingleSecondToProveItsEndDespiteAnUpperBoundAtTheCap() throws Exception {
        Settings s = new Settings("single-second", "opportunities");
        s.size = 1;
        s.maximum = FIRST;
        String a = row(1, FIRST, PRECISE);
        assertSearch(s, List.of(step(s, 1, a).put("X-PW-TOTAL", "100000"), step(s, 2)), a);
    }

    @Test
    void failsExplicitlyWhenARealSearchReachesTheLimitInOneSecond() throws Exception {
        Settings s = new Settings("single-second-cap", "projects");
        s.maximum = FIRST;
        s.pages = 501;
        program(
                s.name,
                List.of(step(s, 1).put("X-PW-TOTAL", "100000").put("generated_pages", 500)));
        Container.ExecResult result = run(s);
        assertSafeFailure(
                result, "search reached the 100000-record limit within one creation second");
        consumed(s.name, 500);
    }

    @Test
    void chargesDiscardedPartitionProbesToThePageBudget() throws Exception {
        Settings s = new Settings("partition-budget", "companies");
        s.size = 1;
        s.pages = 1;
        fails(
                s,
                List.of(step(s, 1, row(13, FIRST, "")).put("X-PW-TOTAL", "100001")),
                "max_pages exhausted before completing the search");
    }

    @Test
    void rejectsOversizedPagesAndInvalidResponseHeaderWithoutPublishing() throws Exception {
        Settings bigger = new Settings("oversized-page", "companies");
        bigger.size = 1;
        fails(
                bigger,
                List.of(step(bigger, 1, row(1, FIRST, ""), row(2, FIRST, ""))),
                "search response contains more records than page_size");
        Settings badHeader = new Settings("bad-header", "companies");
        fails(
                badHeader,
                List.of(step(badHeader, 1).put("X-PW-TOTAL", "-3")),
                "invalid X-PW-TOTAL response header");
    }

    @Test
    void rejectsRepeatedWholePagesInsteadOfDuplicatingTheirRows() throws Exception {
        Settings s = new Settings("duplicate-page", "projects");
        s.size = 1;
        String row = row(1, FIRST, PRECISE);
        program(s.name, List.of(step(s, 1, row), step(s, 2, row)));
        assertSafeFailure(run(s), "search repeated the previous page");
        consumed(s.name, 2);
    }

    @Test
    void validatesIdsDatesWindowAndOrderBeforePublishingAnyPrefix() throws Exception {
        List<String> malformed =
                List.of(
                        "{\"id\":\"22\",\"date_created\":" + FIRST + "}",
                        "{\"id\":9223372036854775808,\"date_created\":" + FIRST + "}",
                        "{\"id\":42,\"date_created\":null}",
                        row(42, LAST + 1, ""),
                        row(42, FIRST, ""),
                        row(1, FIRST + 1, ""),
                        "null");
        List<String> reasons =
                List.of(
                        "id",
                        "id",
                        "date_created",
                        "outside the window",
                        "out of order",
                        "repeats an identifier",
                        "records must be JSON objects");
        for (int i = 0; i < malformed.size(); i++) {
            Settings s = new Settings("invalid-row-" + i, "people");
            fails(s, List.of(step(s, 1, row(1, FIRST + 1, ""), malformed.get(i))), reasons.get(i));
        }
    }

    @Test
    void validatesConfigurationWithoutMakingApiRequests() throws Exception {
        Settings badEmail = new Settings("invalid-email", "people");
        badEmail.username = "invalid-email";
        fails(badEmail, List.of(), "username must be the email address");
        Settings badToken = new Settings("invalid-token", "people");
        badToken.token = "invalid token";
        fails(badToken, List.of(), "token must be a nonblank visible ASCII credential");
        Settings badDates = new Settings("invalid-dates", "people");
        badDates.minimum = LAST + 1;
        fails(badDates, List.of(), "maximum_created_date must be at least");
        Settings badSize = new Settings("invalid-size", "people");
        badSize.size = 201;
        fails(badSize, List.of(), "page_size is outside the permitted range");
        Settings badResource = new Settings("invalid-resource", "unrecognized");
        fails(badResource, List.of(), "resource must name a supported Copper search");
    }

    @Test
    void masksCredentialsAndDoesNotRetryPermanentStatuses() throws Exception {
        for (int status : List.of(400, 401, 403, 404, 422)) {
            Settings s = new Settings("permanent-" + status, "people");
            s.attempts = 3;
            fails(
                    s,
                    List.of(
                            step(s, 1)
                                    .put("status", status)
                                    .put("response", "{\"notice\":\"private-provider-message\"}")),
                    "HTTP " + status);
        }
    }

    @Test
    void retriesTheExactReadOnlyPostWithBothStandardRetryAfterForms() throws Exception {
        Settings seconds = new Settings("retry-seconds", "companies");
        seconds.attempts = 2;
        String result = row(1, FIRST, PRECISE);
        assertSearch(
                seconds,
                List.of(
                        step(seconds, 1).put("status", 429).put("Retry-After", "1"),
                        step(seconds, 1, result)),
                result);
        delayAtLeast(seconds.name, 950);
        Settings date = new Settings("retry-date", "projects");
        date.attempts = 2;
        assertSearch(
                date,
                List.of(
                        step(date, 1).put("status", 429).put("retry_after_date_seconds", 2),
                        step(date, 1, result)),
                result);
        delayAtLeast(date.name, 950);
    }

    @Test
    void boundsTransientRetriesAndDoesNotSleepPastTheOverallDeadline() throws Exception {
        Settings network = new Settings("retry-network", "people");
        network.attempts = 2;
        String a = row(1, FIRST, PRECISE);
        assertSearch(
                network,
                List.of(step(network, 1).put("mode", "disconnect"), step(network, 1, a)),
                a);
        Settings exhausted = new Settings("retry-exhausted", "companies");
        exhausted.attempts = 2;
        fails(
                exhausted,
                List.of(
                        step(exhausted, 1).put("status", 503),
                        step(exhausted, 1).put("status", 503)),
                "retry limit reached after HTTP 503");
        Settings delayed = new Settings("retry-budget", "people");
        delayed.attempts = 3;
        delayed.operation = 2500;
        fails(
                delayed,
                List.of(step(delayed, 1).put("status", 429).put("Retry-After", "300")),
                "retry delay exceeds request deadline");
    }

    @Test
    void handlesGzipAndRejectsIndependentWireAndInflatedBodyCaps() throws Exception {
        Settings ok = new Settings("gzip", "opportunities");
        String a = row(1, FIRST, PRECISE);
        assertSearch(ok, List.of(step(ok, 1, a).put("mode", "gzip")), a);
        for (String mode : List.of("json", "gzip")) {
            Settings limit = new Settings("byte-cap-" + mode, "people");
            limit.bytes = 1024;
            String large = row(1, FIRST, ",\"large\":\"" + "a".repeat(6000) + "\"");
            fails(
                    limit,
                    List.of(step(limit, 1, large).put("mode", mode)),
                    "response exceeds max_response_bytes");
        }
    }

    @Test
    void rejectsEnvelopeMalformedDuplicateAndNonUtf8BodiesWithoutRows() throws Exception {
        List<String> malformed =
                List.of(
                        "{\"data\":[]}",
                        "[{\"id\":1,\"id\":2}]",
                        "[] []",
                        "[",
                        "[{\"id\":1,\"date_created\":" + FIRST + ",\"value\":\"x\"}]");
        for (int i = 0; i < malformed.size(); i++) {
            Settings s = new Settings("bad-json-" + i, "projects");
            ObjectNode step = step(s, 1).put("response", malformed.get(i));
            String reason = i == 0 ? "response must be a root JSON array" : "invalid JSON response";
            if (i == 4) {
                byte[] bytes = malformed.get(i).getBytes(StandardCharsets.UTF_8);
                bytes[bytes.length - 4] = (byte) 0xff;
                step.put("bytes", Base64.getEncoder().encodeToString(bytes));
                reason = "response is not valid UTF-8 JSON";
            }
            fails(s, List.of(step), reason);
        }
        Settings encoding = new Settings("bad-encoding", "projects");
        fails(
                encoding,
                List.of(step(encoding, 1).put("encoding", "br")),
                "unsupported Content-Encoding");
    }

    @Test
    void verifiesTheCertificateAndHostnameAndRejectsRedirects() throws Exception {
        Settings untrusted = new Settings("wrong-ca", "companies");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("wrong-name");
        Settings wrongName = new Settings("wrong-hostname", "companies");
        wrongName.trust = wrongNameTrust;
        fails(wrongName, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("trusted");
        Settings redirect = new Settings("redirect", "people");
        fails(
                redirect,
                List.of(step(redirect, 1).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void interruptsAContinuouslyStreamingResponseAtTheDeadline() throws Exception {
        Settings s = new Settings("deadline", "companies");
        s.operation = 3000;
        s.request = 2000;
        fails(s, List.of(step(s, 1).put("mode", "trickle")), "request deadline exceeded");
        Awaitility.await()
                .atMost(12, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
    }

    @Test
    void cancelsARealSearchBeforeAnyIncompletePageCanPublish() throws Exception {
        Settings s = new Settings("cancel", "opportunities");
        program(s.name, List.of(step(s, 1, row(1, FIRST, "")).put("mode", "trickle")));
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
                    .atMost(12, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
            consumed(s.name, 1);
            assertRows(s.name, List.of());
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresAPendingPageWithoutRepeatingThePreviousPage() throws Exception {
        Settings s = new Settings("page-savepoint", "people");
        s.size = 1;
        String a = row(1, FIRST, PRECISE), b = row(2, LAST, "");
        String id = saveBlocked(s, List.of(step(s, 1, a), step(s, 2, b).put("mode", "partial")));
        assertRows(s.name, expected(a));
        program("page-restored", List.of(step(s, 2, b), step(s, 3)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("page-restored", 2);
        assertRows(s.name, expected(a, b));
    }

    @Test
    void restoresTheRightWindowWithoutProbingOrReplayingTheLeftWindow() throws Exception {
        Settings s = new Settings("window-savepoint", "opportunities");
        s.maximum = FIRST + 1;
        s.size = 1;
        String a = row(1, FIRST, ""), b = row(2, FIRST + 1, PRECISE);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                step(s, 1, a).put("X-PW-TOTAL", "100000"),
                                step(s, FIRST, FIRST, 1, a),
                                step(s, FIRST, FIRST, 2),
                                step(s, FIRST + 1, FIRST + 1, 1, b).put("mode", "partial")));
        assertRows(s.name, expected(a));
        program(
                "window-restored",
                List.of(step(s, FIRST + 1, FIRST + 1, 1, b), step(s, FIRST + 1, FIRST + 1, 2)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("window-restored", 2);
        assertRows(s.name, expected(a, b));
    }

    @Test
    void restoresATerminalSourceWithoutNetworkOrDuplicateFileRows() throws Exception {
        Settings s = new Settings("terminal-savepoint", "companies");
        String a = row(1, FIRST, PRECISE);
        List<JsonNode> wanted = expected(a);
        program(s.name, List.of(step(s, 1, a)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/copper-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, wanted));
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
                tasks.submit(() -> engine.restoreJob("/copper-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, wanted);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void checksThePackagedReaderAtThe32RowBoundaryAndNearTheNativeCap() throws Exception {
        Settings s = new Settings("packaged-script", "people");
        s.size = 40;
        List<String> rows = new ArrayList<>();
        for (int i = 1; i <= 33; i++) {
            rows.add(row(i, FIRST, ",\"detail\":\"synthetic-response-record\""));
        }
        String[] original = rows.toArray(new String[0]);
        for (String mode : List.of("resume", "changed-prefix", "changed-suffix")) {
            List<String> replay = new ArrayList<>(rows);
            if (!"resume".equals(mode)) {
                int index = "changed-prefix".equals(mode) ? 0 : 32;
                replay.set(
                        index, replay.get(index).replace("synthetic-response-record", "changed"));
            }
            String name = "probe-" + mode;
            program(name, List.of(step(s, 1, original), step(s, 1, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 2);
        }

        Settings cap = new Settings("probe-late-cap", "people");
        cap.size = 199;
        String[] finalRows = new String[102];
        for (int i = 0; i < finalRows.length; i++) {
            finalRows[i] = row(99899 + i, FIRST, "");
        }
        program(cap.name, List.of(step(cap, 503, finalRows)));
        success(engine.probe("late-cap"));
        consumed(cap.name, 1);
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String row(long id, long created, String extra) {
        return "{\"id\":" + id + ",\"date_created\":" + created + extra + "}";
    }

    private static ObjectNode step(Settings settings, int page, String... rows) {
        return step(settings, settings.minimum, settings.maximum, page, rows);
    }

    private static ObjectNode step(
            Settings settings, long first, long last, int page, String... rows) {
        ObjectNode request = JSON.createObjectNode();
        request.put("path", "/developer_api/v1/" + settings.resource + "/search");
        request.put("response", "[" + String.join(",", rows) + "]");
        request.putObject("body")
                .put("minimum_created_date", first)
                .put("maximum_created_date", last)
                .put("page_number", page)
                .put("page_size", settings.size)
                .put("sort_by", "date_created")
                .put("sort_direction", "asc");
        return request;
    }

    private void assertSearch(Settings settings, List<ObjectNode> steps, String... expectedRows)
            throws Exception {
        program(settings.name, steps);
        success(run(settings));
        consumed(settings.name, steps.size());
        assertRows(settings.name, expected(expectedRows));
    }

    private static List<JsonNode> expected(String... records) throws IOException {
        List<JsonNode> rows = new ArrayList<>(records.length);
        for (String record : records) {
            JsonNode data = JSON.readTree(record);
            ObjectNode row = JSON.createObjectNode();
            row.set("entity_id", data.path("id"));
            row.set("date_created", data.path("date_created"));
            row.set("data", data);
            rows.add(row);
        }
        return rows;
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
            assertTrue(parsed.path("data").isTextual(), line);
            ObjectNode row = (ObjectNode) parsed;
            row.set("data", JSON.readTree(parsed.path("data").textValue()));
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
        assertSafeFailure(result, reason);
        consumed(settings.name, steps.size());
        assertRows(settings.name, List.of());
    }

    private static void assertSafeFailure(Container.ExecResult result, String reason) {
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(CopperPeer.USERNAME), "username leaked");
        assertFalse(output.contains(CopperPeer.SECRET), "token leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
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
                                CopperPeer.PASSWORD,
                                "-keypass",
                                CopperPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CopperPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/copper-peer/" + name + ".pem";
    }

    /**
     * Configures a search and synthetic developer API credentials for the actual engine.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name, resource;
        String username = CopperPeer.USERNAME,
                token = CopperPeer.SECRET,
                trust = CopperIT.trust,
                config = "/copper.conf";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int pages = 10000, size = 200;
        long minimum = FIRST, maximum = LAST;

        Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        String file() {
            return config;
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.resource=" + resource,
                "api.username=" + username,
                "api.token=" + token,
                "api.certificate=" + trust,
                "api.read_timeout=" + request,
                "api.deadline=" + operation,
                "api.attempts=" + attempts,
                "api.bytes=" + bytes,
                "api.pages=" + pages,
                "api.size=" + size,
                "api.minimum=" + minimum,
                "api.maximum=" + maximum
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/copper-peer";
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
            container.withExtraHost(CopperPeer.HOST, "127.0.0.1");
            container.withExtraHost("copper-trap.invalid", "127.0.0.1");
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
                stage(container, CopperPeer.class);
                stage(container, CopperRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Copper fixture", failure);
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
                    CopperPeer.class.getName(),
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
                    CopperRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/copper-" + name;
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
