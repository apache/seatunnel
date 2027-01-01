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

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateRecoveryProbe;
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
 * Executes CJ Affiliate source jobs using a packaged Zeta engine and a separate HTTPS peer.
 *
 * <p>An independent HTTPS peer verifies raw GraphQL queries and exact committed rows.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CjAffiliateIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final String CID = "00123456";
    private static final String START = "2024-02-29T00:00:00Z";
    private static final String NEXT_DAY = "2024-03-01T00:00:00Z";
    private static final String END = "2024-03-02T00:00:00Z";
    private static String trust, wrongTrust, wrongNameTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust = identity("trusted", CjAffiliatePeer.HOST);
        wrongTrust = identity("untrusted", CjAffiliatePeer.HOST);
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

    @Test
    void readsAllAdvertiserFieldsAndKeepsNativeOriginalAndCorrectionEvents() throws Exception {
        Settings s = new Settings("all-fields");
        s.start = "2024-02-28T19:00:00-05:00";
        s.end = "2024-03-02T09:00:00+09:00";
        String a =
                record(
                        "commission-opaque-original",
                        "2024-02-28T19:00:00-05:00",
                        true,
                        ",\"advCommissionAmountUsd\":\"987654321012345678.0012300\",\"publisherName\":\"出版者🌎\",\"coupon\":null");
        String b =
                record(
                        "commission-opaque-correction",
                        START,
                        false,
                        ",\"originalActionId\":\"commission-opaque-original\",\"correctionReason\":\"fix\",\"advCommissionAmountUsd\":\"-0.0012300\",\"newToFile\":null");
        String c =
                record(
                        "commission-third-event",
                        "2024-03-01T23:59:59.999999999Z",
                        true,
                        ",\"coupon\":\" & / + \",\"actionTrackerId\":\"00022\"");
        ok(
                s,
                List.of(step(START, END, null, page(true, null, a, b, c))),
                wanted(a, START),
                wanted(b, START),
                wanted(c, "2024-03-01T23:59:59.999999999Z"));
    }

    @Test
    void followsShortEmptyAndOpaqueContinuationPagesUntilComplete() throws Exception {
        Settings s = new Settings("opaque-pages");
        String first = "opaque\"quote\\slash +? 👋";
        String last = "opaque-after-empty";
        String a = record(first, START, true, "");
        String b = record("another", START, false, "");
        ok(
                s,
                List.of(
                        step(START, END, null, page(false, first, a)),
                        step(START, END, first, page(false, last)),
                        step(START, END, last, page(true, null, b))),
                wanted(a, START),
                wanted(b, START));
    }

    @Test
    void splitsLongRangeIntoThirtyOneDayWindowsAndResetsPostingCursor() throws Exception {
        Settings s = new Settings("posting-windows");
        s.start = "2024-01-31T04:05:06Z";
        s.end = "2024-04-15T04:05:06Z";
        s.windowDays = 31;
        String second = "2024-03-02T04:05:06Z";
        String third = "2024-04-02T04:05:06Z";
        String a = record("early", "2024-03-02T04:05:05Z", true, "");
        String b = record("edge", third, false, "");
        ok(
                s,
                List.of(
                        step(s.start, second, null, page(false, "early", a)),
                        step(s.start, second, "early", page(true, null)),
                        step(second, third, null, page(true, null)),
                        step(third, s.end, null, page(true, "edge", b))),
                wanted(a, "2024-03-02T04:05:05Z"),
                wanted(b, third));
    }

    @Test
    void acceptsNullableOrOmittedTerminalCursorAndEmptyErrorsArray() throws Exception {
        Settings s = new Settings("terminal-shapes");
        s.windowDays = 1;
        ObjectNode absent = page(true, null);
        ((ObjectNode) absent.path("data").path("advertiserCommissions")).remove("maxCommissionId");
        absent.putArray("errors");
        ok(
                s,
                List.of(
                        step(START, NEXT_DAY, null, absent),
                        step(NEXT_DAY, END, null, page(true, null))));
    }

    @Test
    void stopsAtAnEqualPostingBoundWithZeroTraffic() throws Exception {
        Settings s = new Settings("equal");
        s.end = START;
        ok(s, List.of());
    }

    @Test
    void readsTenThousandCommissionsFromOneNativePage() throws Exception {
        Settings s = new Settings("native-cap");
        String[] records = new String[10000];
        JsonNode[] expected = new JsonNode[records.length];
        for (int i = 0; i < records.length; i++) {
            records[i] = record("cap-" + i, START, i % 2 == 0, "");
            expected[i] = wanted(records[i], START);
        }
        ok(s, List.of(step(s, page(true, null, records))), expected);
    }

    @Test
    void rejectsGraphQlPartialErrorsWithoutPublishingAdvertiserRowsOrProviderText()
            throws Exception {
        Settings s = new Settings("partial-errors");
        ObjectNode response = page(true, null, record("valid-but-partial", START, true, ""));
        response.putArray("errors").addObject().put("message", "private-provider-message");
        fails(s, List.of(step(s, response)), "GraphQL errors");
        assertRows(s.name, List.of());
        Settings malformed = new Settings("malformed-errors");
        response.putNull("errors");
        fails(malformed, List.of(step(malformed, response)), "GraphQL errors");
    }

    @Test
    void rejectsMalformedGraphQlResultAndInconsistentPageMetadata() throws Exception {
        Settings root = new Settings("null-data");
        fails(root, List.of(step(root, JSON.createObjectNode().putNull("data"))), "page metadata");
        for (String variant : List.of("count", "zero-limit", "too-many", "nonboolean")) {
            Settings s = new Settings(variant);
            ObjectNode response = page(true, null, record("native-id", START, false, ""));
            ObjectNode nativePage =
                    (ObjectNode) response.path("data").path("advertiserCommissions");
            switch (variant) {
                case "count":
                    nativePage.put("count", 2);
                    break;
                case "zero-limit":
                    nativePage.put("limit", 0);
                    break;
                case "too-many":
                    ArrayNode rows = nativePage.putArray("records");
                    for (int i = 0; i < 10001; i++) {
                        rows.addObject().put("commissionId", "cap-" + i);
                    }
                    nativePage.put("count", rows.size());
                    break;
                default:
                    nativePage.put("payloadComplete", "true");
            }
            fails(s, List.of(step(s, response)), "page metadata");
            assertRows(s.name, List.of());
        }
    }

    @Test
    void rejectsMissingRepeatedAndInconsistentNativeContinuationIds() throws Exception {
        Settings absent = new Settings("missing-cursor");
        fails(absent, List.of(step(absent, page(false, null))), "maxCommissionId");
        Settings mismatched = new Settings("mismatched-cursor");
        fails(
                mismatched,
                List.of(
                        step(
                                mismatched,
                                page(false, "different", record("first", START, true, "")))),
                "maxCommissionId");
        assertRows(mismatched.name, List.of());
        Settings numeric = new Settings("numeric-cursor");
        ObjectNode response = page(false, null);
        ((ObjectNode) response.path("data").path("advertiserCommissions"))
                .put("maxCommissionId", 1);
        fails(numeric, List.of(step(numeric, response)), "maxCommissionId");
        Settings repeated = new Settings("self-cursor");
        fails(
                repeated,
                List.of(step(repeated, page(false, "a")), step(START, END, "a", page(false, "a"))),
                "maxCommissionId");
        Settings cycle = new Settings("cycle-cursor");
        fails(
                cycle,
                List.of(
                        step(cycle, page(false, "a")),
                        step(START, END, "a", page(false, "b")),
                        step(START, END, "b", page(false, "a"))),
                "maxCommissionId");
    }

    @Test
    void rejectsRepeatedCommissionIdsOnAPageOrAcrossTheCursorBoundary() throws Exception {
        String a = record("already-emitted", START, true, "");
        Settings same = new Settings("repeat-in-page");
        fails(same, List.of(step(same, page(true, null, a, a))), "repeated commissionId");
        assertRows(same.name, List.of());
        Settings boundary = new Settings("repeat-cursor-record");
        fails(
                boundary,
                List.of(
                        step(boundary, page(false, "already-emitted", a)),
                        step(START, END, "already-emitted", page(true, null, a))),
                "repeated commissionId");
    }

    @Test
    void rejectsWrongAdvertiserNonBooleanOriginalAndOutOfWindowDates() throws Exception {
        Settings account = new Settings("wrong-account");
        fails(
                account,
                List.of(
                        step(
                                account,
                                page(
                                        true,
                                        null,
                                        record("foreign", START, true, "")
                                                .replace(CID, "123456")))),
                "advertiserId");
        Settings original = new Settings("original-text");
        fails(
                original,
                List.of(
                        step(
                                original,
                                page(
                                        true,
                                        null,
                                        record("wrong-original", START, true, "")
                                                .replace(
                                                        "\"original\":true",
                                                        "\"original\":\"1\"")))),
                "original");
        for (String date : List.of("2024-02-28T23:59:59.999999999Z", END)) {
            Settings s = new Settings(date.equals(END) ? "exclusive-end" : "before-start");
            fails(
                    s,
                    List.of(step(s, page(true, null, record("bad-time", date, true, "")))),
                    "outside the requested window");
            assertRows(s.name, List.of());
        }
        Settings date = new Settings("malformed-date");
        fails(
                date,
                List.of(
                        step(
                                date,
                                page(
                                        true,
                                        null,
                                        record("bad-time", "2024-02-29T00:00:00", true, "")))),
                "invalid postingDate");
    }

    @Test
    void stopsAtBothPageBudgetsWithoutIssuingOneMoreRequest() throws Exception {
        Settings window = new Settings("window-budget");
        window.maxPages = 1;
        fails(
                window,
                List.of(step(window, page(false, "beyond-window-cap"))),
                "max_pages_per_window");
        Settings scan = new Settings("scan-budget");
        scan.scanPages = 1;
        scan.windowDays = 1;
        fails(scan, List.of(step(START, NEXT_DAY, null, page(true, null))), "max_pages_per_scan");
        Settings exact = new Settings("exact-budget");
        exact.scanPages = 1;
        exact.maxPages = 1;
        ok(exact, List.of(step(exact, page(true, null))));
    }

    @Test
    void validatesPostingOptionsBeforeSendingAuthenticatedQueries() throws Exception {
        Settings missingOffset = new Settings("missing-offset");
        missingOffset.start = "2024-02-29T00:00:00";
        fails(missingOffset, List.of(), "start_date");
        Settings fraction = new Settings("fractional-bound");
        fraction.start = "2024-02-29T00:00:00.001Z";
        fails(fraction, List.of(), "start_date");
        Settings reversed = new Settings("reverse-dates");
        reversed.start = END;
        reversed.end = START;
        fails(reversed, List.of(), "end_date");
        Settings future = new Settings("future");
        future.end = "2999-01-01T00:00:00Z";
        fails(future, List.of(), "end_date");
        Settings cid = new Settings("bad-cid");
        cid.cid = "123e7";
        fails(cid, List.of(), "cid");
        Settings days = new Settings("bad-days");
        days.windowDays = 32;
        fails(days, List.of(), "window_days");
    }

    @Test
    void reportsPermanentHttpFailuresWithoutReplayingOrLeakingTheBearer() throws Exception {
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("http-" + status);
            fails(
                    s,
                    List.of(
                            step(s, page(true, null))
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
    }

    @Test
    void retriesIdenticalReadOnlyQueriesWithRetryAfterAndBoundedAttempts() throws Exception {
        Settings retry = new Settings("retry-after");
        retry.retries = 2;
        ObjectNode step = step(retry, page(true, null));
        ok(
                retry,
                List.of(
                        step.deepCopy().put("status", 429).put("Retry-After", "1"),
                        step.deepCopy().put("status", 503),
                        step));
        delayAtLeast(retry.name, 1000);

        Settings wait = new Settings("retry-wait");
        wait.retries = 1;
        wait.retryDelay = 250;
        fails(
                wait,
                List.of(step(wait, page(true, null)).put("status", 429).put("Retry-After", "4")),
                "max_retry_delay_ms");

        Settings exhausted = new Settings("retry-exhausted");
        exhausted.retries = 1;
        ObjectNode unavailable = step(exhausted, page(true, null)).put("status", 503);
        fails(exhausted, List.of(unavailable, unavailable), "2 attempts");
    }

    @Test
    void pacesSuccessiveWindowsUsingOneReader() throws Exception {
        Settings s = new Settings("pacing");
        s.windowDays = 1;
        s.interval = 650;
        ok(
                s,
                List.of(
                        step(START, NEXT_DAY, null, page(true, null)),
                        step(NEXT_DAY, END, null, page(true, null))));
        delayAtLeast(s.name, 550);
    }

    @Test
    void rejectsUntrustedOrWrongNameCertificatesAndDoesNotForwardRedirects() throws Exception {
        Settings ca = new Settings("wrong-ca");
        ca.trust = wrongTrust;
        fails(ca, List.of(), "certificate");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san");
            san.trust = wrongNameTrust;
            fails(san, List.of(), "certificate");
        } finally {
            selectIdentity("trusted");
        }
        Settings redirect = new Settings("redirect");
        fails(
                redirect,
                List.of(
                        step(redirect, page(true, null))
                                .put("status", 302)
                                .put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void preservesGzipWithUnicodeAndBoundsDecodedAndWireBodies() throws Exception {
        Settings gzip = new Settings("gzip");
        String row =
                record("gzip-native", START, true, ",\"publisherName\":\"市场🌏\",\"coupon\":null");
        ok(
                gzip,
                List.of(step(gzip, page(true, null, row)).put("mode", "gzip")),
                wanted(row, START));
        for (String mode : List.of("json", "gzip")) {
            Settings tiny = new Settings("body-" + mode);
            tiny.bytes = 256;
            String large =
                    record(
                            "oversized",
                            START,
                            true,
                            ",\"advertiserName\":\"" + "x".repeat(6000) + "\"");
            fails(
                    tiny,
                    List.of(step(tiny, page(true, null, large)).put("mode", mode)),
                    "max_response_bytes");
        }
    }

    @Test
    void rejectsMalformedUtf8DuplicateJsonKeysAndTrailingJson() throws Exception {
        byte[] malformed = new byte[] {'{', '"', (byte) 0xff, '"', ':', '0', '}'};
        Settings utf8 = new Settings("bad-utf8");
        fails(
                utf8,
                List.of(
                        step(utf8, page(true, null))
                                .put("bytes", Base64.getEncoder().encodeToString(malformed))),
                "UTF-8");
        Settings duplicate = new Settings("duplicate-json-key");
        fails(
                duplicate,
                List.of(
                        step(duplicate, page(true, null))
                                .put("response", "{\"data\":null,\"data\":{}}")),
                "JSON");
        Settings trailing = new Settings("trailing-json");
        fails(trailing, List.of(step(trailing, page(true, null)).put("response", "{} {}")), "JSON");
    }

    @Test
    void boundsATricklingGraphQlBodyAndDoesNotPublishIt() throws Exception {
        Settings s = new Settings("deadline");
        s.request = 2000;
        s.operation = 3000;
        fails(s, List.of(step(s, page(true, null)).put("mode", "trickle")), "CJ Affiliate");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0));
        long end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(end - start < 6000L);
        assertRows(s.name, List.of());
    }

    @Test
    void cancelsARealJobWhileThePeerIsSendingAnIncompleteResponse() throws Exception {
        Settings s = new Settings("cancel");
        program(s.name, List.of(step(s, page(true, null)).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file, id, s.variables()));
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
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresAnUnfinishedCursorWithoutRequestingThePriorPageAgain() throws Exception {
        Settings s = new Settings("cursor-savepoint");
        String a = record("before-checkpoint", START, true, "");
        String b = record("after-checkpoint", START, false, "");
        ObjectNode pending = step(START, END, "before-checkpoint", page(true, null, b));
        String id =
                saveBlocked(
                        s,
                        List.of(
                                step(s, page(false, "before-checkpoint", a)),
                                pending.deepCopy().put("mode", "partial")));
        program("cursor-restored", List.of(pending));
        success(engine.restoreJob(s.file, id, s.variables()));
        consumed("cursor-restored", 1);
        assertRows(s.name, List.of(wanted(a, START), wanted(b, START)));
    }

    @Test
    void restoresAnUnfinishedPostingWindowWithoutReplayingACompletedWindow() throws Exception {
        Settings s = new Settings("date-savepoint");
        s.windowDays = 1;
        String a = record("prior-window", START, true, "");
        String b = record("current-window", NEXT_DAY, true, "");
        ObjectNode pending = step(NEXT_DAY, END, null, page(true, null, b));
        String id =
                saveBlocked(
                        s,
                        List.of(
                                step(START, NEXT_DAY, null, page(true, null, a)),
                                pending.deepCopy().put("mode", "partial")));
        program("date-restored", List.of(pending));
        success(engine.restoreJob(s.file, id, s.variables()));
        consumed("date-restored", 1);
        assertRows(s.name, List.of(wanted(a, START), wanted(b, NEXT_DAY)));
    }

    @Test
    void restoresATerminalScanWithZeroTrafficAndNoDuplicateCommittedRows() throws Exception {
        Settings s = new Settings("terminal-savepoint");
        String row = record("last", START, true, ",\"advertiserName\":\"广告主🌎\"");
        List<JsonNode> expected = List.of(wanted(row, START));
        program(s.name, List.of(step(s, page(true, null, row))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/cj-affiliate-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, expected));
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
                tasks.submit(
                        () -> engine.restoreJob("/cj-affiliate-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
            consumed("terminal-restored", 0);
            assertRows(s.name, expected);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesPackagedRowReplayAndRejectsChangesToTheSavedPage() throws Exception {
        String[] rows = new String[33];
        for (int i = 0; i < rows.length; ++i) {
            rows[i] =
                    record(
                            "commission-" + (i + 1),
                            START,
                            true,
                            ",\"publisherName\":\"synthetic-response-record\"");
        }
        ObjectNode first = step(START, END, null, page(true, null, rows));
        for (String mode : List.of("resume", "changed-prefix", "changed-suffix")) {
            String[] replay = rows.clone();
            if (!mode.equals("resume")) {
                int index = mode.equals("changed-prefix") ? 0 : 32;
                replay[index] =
                        record(
                                "commission-" + (index + 1),
                                START,
                                true,
                                ",\"publisherName\":\"changed-native-field\"");
            }
            String name = "probe-" + mode;
            List<ObjectNode> steps =
                    List.of(first, step(START, END, null, page(true, null, replay)));
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private void ok(Settings settings, List<ObjectNode> steps, JsonNode... expected)
            throws Exception {
        program(settings.name, steps);
        success(run(settings));
        consumed(settings.name, steps.size());
        assertRows(settings.name, List.of(expected));
    }

    private static ObjectNode step(Settings settings, ObjectNode response) {
        return step(settings.start, settings.end, null, response);
    }

    private static ObjectNode step(
            String since, String before, String cursor, ObjectNode response) {
        ObjectNode step =
                JSON.createObjectNode()
                        .put("cid", CID)
                        .put("since", since)
                        .put("before", before)
                        .put("response", response.toString());
        if (cursor != null) {
            step.put("cursor", cursor);
        }
        return step;
    }

    private static ObjectNode page(boolean complete, String next, String... records)
            throws IOException {
        ObjectNode response = JSON.createObjectNode();
        ObjectNode page = response.putObject("data").putObject("advertiserCommissions");
        page.put("limit", 10000).put("payloadComplete", complete).put("count", records.length);
        page.put("maxCommissionId", next);
        ArrayNode array = page.putArray("records");
        for (String record : records) {
            array.add(JSON.readTree(record));
        }
        return response;
    }

    private static String record(String id, String posting, boolean original, String fields) {
        return "{\"commissionId\":"
                + JSON.getNodeFactory().textNode(id)
                + ",\"advertiserId\":\""
                + CID
                + "\",\"postingDate\":\""
                + posting
                + "\",\"original\":"
                + original
                + ",\"orderId\":\"shared-order\""
                + fields
                + "}";
    }

    private static JsonNode wanted(String record, String utcPosting) throws IOException {
        JsonNode nativeRow = JSON.readTree(record);
        ObjectNode expected =
                JSON.createObjectNode()
                        .put("commission_id", nativeRow.path("commissionId").textValue())
                        .put("advertiser_id", CID)
                        .put("posting_date", utcPosting)
                        .put("original", nativeRow.path("original").booleanValue());
        expected.set("record", nativeRow);
        return expected;
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file, id, s.variables()));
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
            assertTrue(
                    parsed.isObject() && parsed.size() == 5 && parsed.path("original").isBoolean(),
                    line);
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
        return engine.executeJob(settings.file, jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(CjAffiliatePeer.TOKEN), "bearer token leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
        consumed(settings.name, steps.size());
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
                                "CN=" + hostname,
                                "-ext",
                                "SAN=dns:" + hostname,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                CjAffiliatePeer.PASSWORD,
                                "-keypass",
                                CjAffiliatePeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CjAffiliatePeer.PASSWORD.toCharArray());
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
     * Carries synthetic advertiser bounds and deterministic transport settings for a job.
     *
     * <p>The engine receives these values as distinct command-line arguments.
     */
    private static final class Settings {
        final String name;
        String trust = CjAffiliateIT.trust;
        String cid = CID;
        String start = START;
        String end = END;
        int windowDays = 30;
        int request = 60000;
        int operation = 70000;
        int retries;
        int interval;
        int retryDelay = 60000;
        int bytes = 16777216;
        int maxPages = 10000;
        int scanPages = 100000;
        final String file = "/cj-affiliate.conf";

        Settings(String name) {
            this.name = name;
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.token=" + CjAffiliatePeer.TOKEN,
                "api.cid=" + cid,
                "api.start=" + start,
                "api.end=" + end,
                "api.window_days=" + windowDays,
                "api.certificate=" + trust,
                "api.request_timeout=" + request,
                "api.operation_timeout=" + operation,
                "api.retries=" + retries,
                "api.retry_delay=" + retryDelay,
                "api.bytes=" + bytes,
                "api.max_pages=" + maxPages,
                "api.scan_pages=" + scanPages,
                "api.interval=" + interval
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/cj-affiliate-peer";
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
            container.withExtraHost(CjAffiliatePeer.HOST, "127.0.0.1");
            container.withExtraHost("cj-affiliate-trap.invalid", "127.0.0.1");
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
                stage(container, CjAffiliatePeer.class);
                stage(container, CjAffiliateRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java CJ Affiliate fixture", failure);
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
                    CjAffiliatePeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/cj-affiliate.conf",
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
                            + "/libs/*:"
                            + SEATUNNEL_HOME
                            + "starter/"
                            + getStartModuleName()
                            + ".jar:/tmp/seatunnel/lib/*:/tmp/seatunnel/connectors/*",
                    CjAffiliateRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/cj-affiliate-" + name;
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
