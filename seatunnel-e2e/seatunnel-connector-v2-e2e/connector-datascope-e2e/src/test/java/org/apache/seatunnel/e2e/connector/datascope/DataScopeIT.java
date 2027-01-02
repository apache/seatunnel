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
package org.apache.seatunnel.e2e.connector.datascope;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeRecoveryProbe;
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
 * Verifies native DataScope resources through the real Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, native date formats, account timezones and
 * fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DataScopeIT extends TestSuiteBase {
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
        trust = identity("trusted", DataScopePeer.HOST);
        wrongTrust = identity("untrusted", DataScopePeer.HOST);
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
    private static final String FIRST = "2024-02-29T00:00:00Z", LAST = "2024-03-01T00:00:00Z";

    @Test
    void readsAllFourOriginalResourcesWithRawAuthenticationAndNativeIdentifiers() throws Exception {
        Settings s = new Settings("all-resources");
        s.resources = "locations,answers,lists,notifications";
        s.metadata = "list +/= 数据";
        String location = nativeRow("locations", "9223372036854775808123", null, EXTRA),
                answer = nativeRow("answers", "2", FIRST, EXTRA),
                list = nativeRow("lists", "3", null, ",\"metadata_type\":\"list +/= 数据\""),
                notification =
                        nativeRow(
                                "notifications",
                                "\"opaque-notification+/=数据\"",
                                FIRST,
                                ",\"url\":\"https://datascope-trap.invalid/private\"");
        program(
                s.name,
                List.of(
                        catalog("locations", location),
                        answers("2024-02-28", "2024-03-01", 0, 200, answer),
                        answers("2024-02-28", "2024-03-01", 1, 200),
                        listStep(list, s.metadata),
                        notifications("28/02/2024", "01/03/2024", notification)));
        success(run(s));
        consumed(s.name, 5);
        assertRows(
                s.name,
                List.of(
                        expected("locations", location),
                        expected("answers", answer),
                        expected("lists", list),
                        expected("notifications", notification)));
    }

    @Test
    void partitionsLeapDaysWithDifferentNativeDateFormatsAndHalfOpenLocalFiltering()
            throws Exception {
        Settings s = new Settings("leap-windows");
        s.resources = "answers,notifications";
        s.end = "2024-03-02";
        String before = nativeRow("answers", "1", "2024-02-28T23:59:59.999999999Z", ""),
                first = nativeRow("answers", "2", FIRST, ""),
                legacy = nativeRow("answers", "3", "29/02/2024 23:59", ""),
                second = nativeRow("answers", "4", LAST, ""),
                end = nativeRow("answers", "5", "2024-03-02T00:00:00Z", "");
        String[] raw = {before, first, legacy, second, end};
        String notice1 = nativeRow("notifications", "\"a\"", FIRST, ""),
                notice2 = nativeRow("notifications", "\"b\"", LAST, "");
        program(
                s.name,
                List.of(
                        answers("2024-02-28", "2024-03-01", 0, 200, raw),
                        answers("2024-02-28", "2024-03-01", 5, 200),
                        answers("2024-02-29", "2024-03-02", 0, 200, raw),
                        answers("2024-02-29", "2024-03-02", 5, 200),
                        notifications("28/02/2024", "01/03/2024", notice1, notice2),
                        notifications("29/02/2024", "02/03/2024", notice1, notice2)));
        success(run(s));
        consumed(s.name, 6);
        assertRows(
                s.name,
                List.of(
                        expected("answers", first),
                        expected("answers", legacy),
                        expected("answers", second),
                        expected("notifications", notice1),
                        expected("notifications", notice2)));
    }

    @Test
    void advancesByRawFilteredCountsAndContinuesShortPagesUntilTheNativeEmptyPage()
            throws Exception {
        Settings s = new Settings("filtered-short");
        s.resources = "answers";
        s.page = 4;
        String outside = nativeRow("answers", "1", "2024-02-28T00:00:00Z", ""),
                included = nativeRow("answers", "2", FIRST, EXTRA);
        program(
                s.name,
                List.of(
                        answers("2024-02-28", "2024-03-01", 0, 4, outside),
                        answers("2024-02-28", "2024-03-01", 1, 4, included),
                        answers("2024-02-28", "2024-03-01", 2, 4)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("answers", included)));
    }

    @Test
    void honorsAccountTimezoneAcrossTheTwentyThreeHourSpringDay() throws Exception {
        Settings s = new Settings("spring-day");
        s.resources = "notifications";
        s.start = "2024-03-10";
        s.end = "2024-03-11";
        s.zone = "America/New_York";
        String before = nativeRow("notifications", "\"before\"", "2024-03-10T04:59:59Z", ""),
                lower = nativeRow("notifications", "\"lower\"", "2024-03-10T05:00:00Z", ""),
                late = nativeRow("notifications", "\"late\"", "2024-03-11T03:59:59.999999999Z", ""),
                upper = nativeRow("notifications", "\"upper\"", "2024-03-11T04:00:00Z", "");
        program(
                s.name,
                List.of(notifications("09/03/2024", "11/03/2024", before, lower, late, upper)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name, List.of(expected("notifications", lower), expected("notifications", late)));
    }

    @Test
    void acceptsOriginalMinutePrecisionAndOffsetStartInstantsWithoutWideningOutput()
            throws Exception {
        int i = 0;
        for (String start : List.of("29/02/2024 12:15", "2024-02-29T13:15:00+01:00")) {
            Settings s = new Settings("subday-" + i++);
            s.resources = "notifications";
            s.start = start;
            String before = nativeRow("notifications", "\"before\"", "2024-02-29T12:14:59Z", ""),
                    at = nativeRow("notifications", "\"at\"", "2024-02-29T12:15:00Z", ""),
                    end = nativeRow("notifications", "\"end\"", LAST, "");
            program(s.name, List.of(notifications("28/02/2024", "01/03/2024", before, at, end)));
            success(run(s));
            consumed(s.name, 1);
            assertRows(s.name, List.of(expected("notifications", at)));
        }
    }

    @Test
    void rejectsAmbiguousAndNonexistentNativeWallTimesInsteadOfGuessingAnOffset() throws Exception {
        String[][] cases = {
            {"2024-03-10", "2024-03-11", "10/03/2024 02:30", "09/03/2024", "11/03/2024"},
            {"2024-11-03", "2024-11-04", "03/11/2024 01:30", "02/11/2024", "04/11/2024"}
        };
        for (int i = 0; i < cases.length; i++) {
            Settings s = new Settings("dst-ambiguous-" + i);
            s.resources = "notifications";
            s.start = cases[i][0];
            s.end = cases[i][1];
            s.zone = "America/New_York";
            fails(
                    s,
                    List.of(
                            notifications(
                                    cases[i][3],
                                    cases[i][4],
                                    nativeRow("notifications", "1", cases[i][2], ""))),
                    "ambiguous or nonexistent created_at");
        }
    }

    @Test
    void rejectsMalformedArraysIdentifiersDatesAndDuplicateRowsBeforePublication()
            throws Exception {
        String[] invalid = {
            "{}",
            "null",
            "[null]",
            "[{\"id\":0}]",
            "[{\"id\":\"1\"}]",
            "[{\"id\":1},{\"id\":1}]",
            "[{\"id\":1,\"id\":2}]",
            "[{\"id\":1}] []"
        };
        String[] reasons = {
            "expected a JSON response array",
            "expected a JSON response array",
            "invalid or missing native id",
            "invalid or missing native id",
            "invalid or missing native id",
            "duplicated native ID",
            "invalid UTF-8 JSON response",
            "invalid UTF-8 JSON response"
        };
        for (int i = 0; i < invalid.length; i++)
            fails(
                    new Settings("malformed-" + i),
                    List.of(get("locations", invalid[i])),
                    reasons[i]);
        Settings missing = new Settings("missing-date");
        missing.resources = "answers";
        fails(
                missing,
                List.of(
                        answers(
                                "2024-02-28",
                                "2024-03-01",
                                0,
                                200,
                                nativeRow("answers", "1", null, ""))),
                "missing or invalid created_at");
        Settings limit = new Settings("page-over-limit");
        limit.resources = "answers";
        limit.page = 1;
        fails(
                limit,
                List.of(
                        answers(
                                "2024-02-28",
                                "2024-03-01",
                                0,
                                1,
                                nativeRow("answers", "1", FIRST, ""),
                                nativeRow("answers", "2", FIRST, ""))),
                "exceeds the requested limit");
    }

    @Test
    void enforcesDecodedLimitsForNegotiatedGzipAndRejectsWrongMediaOrUtf8() throws Exception {
        Settings gzip = new Settings("gzip-ok");
        String row = nativeRow("locations", "1", null, EXTRA);
        program(gzip.name, List.of(catalog("locations", row).put("mode", "gzip")));
        success(run(gzip));
        consumed(gzip.name, 1);
        assertRows(gzip.name, List.of(expected("locations", row)));
        Settings large = new Settings("gzip-limit");
        large.bytes = 1024;
        fails(
                large,
                List.of(
                        catalog(
                                        "locations",
                                        nativeRow(
                                                "locations",
                                                "1",
                                                null,
                                                ",\"text\":\"" + "x".repeat(1200) + "\""))
                                .put("mode", "gzip")),
                "response exceeds max_response_bytes");
        fails(
                new Settings("mime"),
                List.of(catalog("locations", row).put("mime", "text/html")),
                "expected Content-Type application/json");
        fails(
                new Settings("utf8"),
                List.of(
                        get("locations", "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '[', '"', (byte) 0xc3, '(', '"', ']'
                                                        }))),
                "invalid UTF-8 JSON response");
    }

    @Test
    void rejectsCorruptGzipAndInvalidTraversalOptionsBeforeAnyRecordCanCommit() throws Exception {
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            fails(
                    new Settings(mode),
                    List.of(
                            catalog("locations", nativeRow("locations", "1", null, EXTRA))
                                    .put("mode", mode)),
                    "HTTPS retry budget exhausted");
        }
        for (String key :
                List.of(
                        "page_size",
                        "window_days",
                        "max_requests",
                        "end_date",
                        "account_timezone",
                        "start_date")) {
            Settings s = new Settings("invalid-option-" + key);
            if (key.equals("page_size")) s.page = 201;
            if (key.equals("window_days")) s.window = 0;
            if (key.equals("max_requests")) s.requests = 0;
            if (key.equals("end_date")) s.end = "2024-02-28";
            if (key.equals("account_timezone")) s.zone = "Invalid/Nowhere";
            if (key.equals("start_date")) {
                s.start = null;
                s.resources = "answers";
            }
            fails(s, List.of(), key);
        }
    }

    @Test
    void honorsNativeHtmlRateLimitsRetryAfterAndExplicitAttemptBudgets() throws Exception {
        for (String mode : List.of("html", "seconds", "date", "503-zero")) {
            Settings s = new Settings("retry-" + mode);
            s.attempts = 2;
            ObjectNode retry =
                    get("locations", "<html>private-provider-message</html>")
                            .put("status", mode.equals("503-zero") ? 503 : 429)
                            .put("mime", "text/html");
            if (mode.equals("seconds")) retry.put("Retry-After", "1");
            if (mode.equals("date")) retry.put("retry_after_date_seconds", 3);
            if (mode.equals("503-zero")) retry.put("Retry-After", "0");
            String row = nativeRow("locations", "1", null, EXTRA);
            program(s.name, List.of(retry, catalog("locations", row)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, List.of(expected("locations", row)));
            delayAtLeast(s.name, mode.equals("date") ? 1500 : mode.equals("503-zero") ? 150 : 900);
        }
        Settings exhausted = new Settings("attempts");
        exhausted.attempts = 2;
        fails(
                exhausted,
                List.of(
                        get("locations", "").put("status", 500),
                        get("locations", "").put("status", 500)),
                "HTTP 500 retry budget exhausted");
        Settings budget = new Settings("retry-budget");
        budget.attempts = 2;
        budget.timeout = 1000;
        fails(
                budget,
                List.of(get("locations", "").put("status", 429).put("Retry-After", "60")),
                "retry delay exceeds request deadline");
    }

    @Test
    void failsPermanentPermissionsAndRejectsRedirectOrUntrustedTlsWithoutForwardingTheKey()
            throws Exception {
        for (int status : List.of(401, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.attempts = 3;
            fails(
                    s,
                    List.of(get("locations", "private-provider-message").put("status", status)),
                    "HTTP " + status);
        }
        fails(
                new Settings("redirect"),
                List.of(get("locations", "").put("status", 302).put("mode", "redirect")),
                "HTTP 302");
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "TLS certificate or hostname validation failed");
        selectIdentity("wrong-name");
        Settings hostname = new Settings("wrong-name");
        hostname.trust = wrongNameTrust;
        fails(hostname, List.of(), "TLS certificate or hostname validation failed");
        selectIdentity("trusted");
    }

    @Test
    void appliesNativeRequestPacingAndStopsContinuouslyReadableBodiesAtTheDeadline()
            throws Exception {
        Settings paced = new Settings("paced");
        paced.resources = "locations,lists";
        paced.interval = 350;
        program(paced.name, List.of(catalog("locations"), catalog("lists")));
        success(run(paced));
        consumed(paced.name, 2);
        delayAtLeast(paced.name, 325);
        assertRows(paced.name, List.of());
        Settings trickle = new Settings("trickle");
        trickle.timeout = 1500;
        fails(trickle, List.of(get("locations", "[").put("mode", "trickle")), "request");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(trickle.name + ".disconnect"));
        long begin = Long.parseLong(engine.lines(trickle.name + ".started").get(0)),
                end = Long.parseLong(engine.lines(trickle.name + ".disconnect").get(0));
        assertTrue(end - begin < 10000, "continuous progress cannot extend the page deadline");
    }

    @Test
    void boundsLogicalRequestsAndCancelsAnUnfinishedNativeResponseWithoutRows() throws Exception {
        Settings budget = new Settings("request-budget");
        budget.resources = "answers";
        budget.requests = 1;
        fails(
                budget,
                List.of(
                        answers(
                                "2024-02-28",
                                "2024-03-01",
                                0,
                                200,
                                nativeRow("answers", "1", "2024-02-28T00:00:00Z", ""))),
                "max_requests exhausted");
        Settings s = new Settings("cancel");
        program(
                s.name,
                List.of(
                        catalog("locations", nativeRow("locations", "1", null, EXTRA))
                                .put("mode", "partial")));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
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
    void restoresACommittedCatalogBoundaryWithoutRefetchingThePreviousResource() throws Exception {
        Settings s = new Settings("resource-savepoint");
        s.resources = "locations,lists";
        String first = nativeRow("locations", "1", null, EXTRA),
                next = nativeRow("lists", "2", null, EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                catalog("locations", first),
                                catalog("lists", next).put("mode", "partial")));
        assertRows(s.name, List.of(expected("locations", first)));
        program("resource-restored", List.of(catalog("lists", next)));
        success(s.runJob(engine, id, true));
        consumed("resource-restored", 1);
        assertRows(s.name, List.of(expected("locations", first), expected("lists", next)));
    }

    @Test
    void restoresAnAnswerOffsetOrRejectsAnOverlappingPageWithoutReplayingTheCommittedPrefix()
            throws Exception {
        for (boolean overlap : List.of(false, true)) {
            Settings s = new Settings("answer-savepoint-" + overlap);
            s.resources = "answers";
            String a = nativeRow("answers", "1", FIRST, EXTRA),
                    b = nativeRow("answers", "2", FIRST, EXTRA),
                    c = nativeRow("answers", "3", FIRST, EXTRA);
            String id =
                    saveBlocked(
                            s,
                            List.of(
                                    answers("2024-02-28", "2024-03-01", 0, 200, a, b),
                                    answers("2024-02-28", "2024-03-01", 2, 200, c)
                                            .put("mode", "partial")));
            assertRows(s.name, List.of(expected("answers", a), expected("answers", b)));
            program(
                    "answer-restored-" + overlap,
                    overlap
                            ? List.of(answers("2024-02-28", "2024-03-01", 2, 200, b, a))
                            : List.of(
                                    answers("2024-02-28", "2024-03-01", 2, 200, c),
                                    answers("2024-02-28", "2024-03-01", 3, 200)));
            Container.ExecResult result = s.runJob(engine, id, true);
            if (overlap) {
                assertNotEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
                assertTrue(
                        (result.getStdout() + result.getStderr())
                                .contains("answers offset overlaps the preceding page"));
            } else success(result);
            consumed("answer-restored-" + overlap, overlap ? 1 : 2);
            assertRows(
                    s.name,
                    overlap
                            ? List.of(expected("answers", a), expected("answers", b))
                            : List.of(
                                    expected("answers", a),
                                    expected("answers", b),
                                    expected("answers", c)));
        }
    }

    @Test
    void restoresATerminalSavepointWithoutAnyAuthenticatedRequestOrDuplicateRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/datascope-terminal.conf";
        String row = nativeRow("locations", "1", null, EXTRA);
        program(s.name, List.of(catalog("locations", row)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, List.of(expected("locations", row))));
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
        Future<Container.ExecResult> resumed = tasks.submit(() -> s.runJob(engine, id, true));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, List.of(expected("locations", row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesExact32Of33ReplayIdentityScopeAndFilteredInputAgainstPackagedReaders()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "filtered-change")) {
            boolean filtered = mode.equals("filtered-change");
            List<String> first = new ArrayList<>();
            for (int i = 0; i < 33; i++)
                first.add(
                        nativeRow(
                                filtered ? "answers" : "locations",
                                Integer.toString(i + 1),
                                filtered ? FIRST : null,
                                ",\"marker\":\"synthetic-response-record\""));
            if (filtered)
                first.add(
                        nativeRow(
                                "answers",
                                "100",
                                "2024-02-28T00:00:00Z",
                                ",\"marker\":\"outside\""));
            List<String> second = new ArrayList<>(first);
            if (mode.startsWith("changed-")) {
                int i = mode.endsWith("prefix") ? 0 : 32;
                second.set(i, second.get(i).replace("synthetic-response-record", "changed"));
            }
            if (filtered) second.set(33, second.get(33).replace("outside", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 0; i < second.size(); i++) {
                    ObjectNode object = (ObjectNode) JSON.readTree(second.get(i));
                    ObjectNode reordered =
                            JSON.createObjectNode()
                                    .put("marker", "synthetic-response-record")
                                    .put("id", object.path("id").intValue());
                    second.set(i, reordered.toString());
                }
            List<ObjectNode> script = new ArrayList<>();
            if (filtered) {
                script.add(
                        answers("2024-02-28", "2024-03-01", 0, 200, first.toArray(new String[0])));
                script.add(
                        answers("2024-02-28", "2024-03-01", 0, 200, second.toArray(new String[0])));
            } else {
                script.add(catalog("locations", first.toArray(new String[0])));
                script.add(catalog("locations", second.toArray(new String[0])));
            }
            program("probe-" + mode, script);
            success(engine.probe(mode));
            consumed("probe-" + mode, 2);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String nativeRow(String resource, String id, String created, String extra) {
        return "{\""
                + (resource.equals("answers") ? "form_answer_id" : "id")
                + "\":"
                + id
                + (created == null
                        ? ""
                        : ",\"created_at\":" + JSON.getNodeFactory().textNode(created))
                + extra
                + "}";
    }

    private static JsonNode expected(String resource, String record) throws IOException {
        JsonNode nativeValue = JSON.readTree(record);
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put(
                                "record_id",
                                nativeValue
                                        .path(resource.equals("answers") ? "form_answer_id" : "id")
                                        .asText());
        if (nativeValue.path("created_at").isTextual())
            row.put("created_at", nativeValue.path("created_at").textValue());
        else row.putNull("created_at");
        row.set("payload", nativeValue);
        return row;
    }

    private static ObjectNode get(String path, String raw) {
        return JSON.createObjectNode().put("path", "/api/external/" + path).put("response", raw);
    }

    private static ObjectNode catalog(String resource, String... rows) {
        return get(
                resource.equals("lists") ? "metadata_objects" : resource,
                "[" + String.join(",", rows) + "]");
    }

    private static ObjectNode answers(
            String start, String end, long offset, int limit, String... rows) {
        ObjectNode step = get("v2/answers", "[" + String.join(",", rows) + "]");
        step.putObject("query")
                .put("start", start)
                .put("end", end)
                .put("offset", Long.toString(offset))
                .put("limit", Integer.toString(limit));
        return step;
    }

    private static ObjectNode notifications(String start, String end, String... rows) {
        ObjectNode step = catalog("notifications", rows);
        step.putObject("query").put("start", start).put("end", end);
        return step;
    }

    private static ObjectNode listStep(String row, String metadata) {
        ObjectNode step = catalog("lists", row);
        step.putObject("query").put("metadata_type", metadata);
        return step;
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
        return settings.runJob(engine, jobId(), false);
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DataScopePeer.SECRET), "client secret leaked");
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
                                DataScopePeer.PASSWORD,
                                "-keypass",
                                DataScopePeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DataScopePeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/datascope-peer/" + name + ".pem";
    }

    /**
     * Builds a native source object before plugin discovery.
     *
     * <p>The synthetic credential is passed as an argv variable.
     */
    private static final class Settings {
        final String name;
        String trust = DataScopeIT.trust, config = "/datascope.conf";
        String resources = "locations",
                start = "2024-02-29",
                end = "2024-03-01",
                zone = "UTC",
                metadata;
        int parallelism = 1,
                window = 1,
                page = 200,
                interval = 0,
                timeout = 60000,
                attempts = 1,
                bytes = 8388608,
                requests = 100;

        Settings(String name) {
            this.name = name;
        }

        private Container.ExecResult runJob(Engine engine, String id, boolean restore)
                throws Exception {
            // The container discovers plugins before the CLI applies job variables.
            Path template = ContainerUtil.getResourcesFile(config).toPath();
            String document = Files.readString(template);
            String marker = "DataScope {}";
            if (!document.contains(marker)) {
                throw new IOException("Missing DataScope source in " + config);
            }
            Path job = Files.createTempFile(template.getParent(), "datascope-job-", ".conf");
            try {
                Files.writeString(job, document.replace(marker, "DataScope " + source()));
                String resource = "/" + job.getFileName();
                String[] variables = {"api.output=" + name, "api.token=" + DataScopePeer.SECRET};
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
                            .put("parallelism", parallelism)
                            .put("plugin_output", "datascope_rows")
                            .put("token", "${api.token}")
                            .put("endpoint", "https://" + DataScopePeer.HOST)
                            .put("trust_certificate", trust)
                            .put("account_timezone", zone)
                            .put("window_days", window)
                            .put("page_size", page)
                            .put("min_request_interval_ms", interval)
                            .put("request_timeout_ms", timeout)
                            .put("max_attempts", attempts)
                            .put("max_response_bytes", bytes)
                            .put("max_requests", requests);
            if (start != null) source.put("start_date", start);
            if (end != null) source.put("end_date", end);
            ArrayNode selected = source.putArray("resources");
            for (String resource : resources.split(",")) selected.add(resource);
            if (metadata != null) source.put("metadata_type", metadata);
            return source;
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/datascope-peer";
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
            container.withExtraHost(DataScopePeer.HOST, "127.0.0.1");
            container.withExtraHost("datascope-trap.invalid", "127.0.0.1");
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
                stage(container, DataScopePeer.class);
                stage(container, DataScopeRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java DataScope fixture", failure);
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
                    DataScopePeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/datascope.conf",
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
                    DataScopeRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/datascope-" + name;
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
