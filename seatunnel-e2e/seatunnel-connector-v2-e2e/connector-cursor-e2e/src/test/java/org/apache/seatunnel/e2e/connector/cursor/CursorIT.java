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
package org.apache.seatunnel.e2e.connector.cursor;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.cursor.CursorRecoveryProbe;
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
 * Verifies native Cursor team reports through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures validate each native request, response envelope, date interval and
 * billing cycle alongside a transactional sink.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CursorIT extends TestSuiteBase {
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
        trust = identity("trusted", CursorPeer.HOST);
        wrongTrust = identity("untrusted", CursorPeer.HOST);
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

    private static final long DAY = 86_400_000L;
    private static final long FIRST = 1_704_067_200_000L;
    private static final long END = FIRST + 2 * DAY - 1;
    private static final long CYCLE = 1_703_980_800_000L;
    private static final String MEMBER =
            "{\"id\":\"user_sample\",\"email\":\"member@example.invalid\","
                    + "\"name\":\"Ada\",\"role\":\"member\",\"isRemoved\":true}";
    private static final String SPEND =
            "{\"userId\":\"user_sample\",\"email\":\"member@example.invalid\","
                    + "\"monthExtra\":null,\"monthlyLimitDollars\":null,\"spendCents\":2450.125487,"
                    + "\"overallSpendCents\":123456789012345678.12345678900,\"extension\":{\"bill\":true}}";

    @Test
    void readsTheFourNativeOperationsWithExactBasicAndFiveColumns() throws Exception {
        Settings members = new Settings("members", "members");
        members.start = "ignored-on-members";
        assertSearch(
                members,
                List.of(members(MEMBER)),
                project("user_sample", "member@example.invalid", null, null, MEMBER));

        Settings daily = new Settings("daily", "daily_usage");
        String record = dailyRow(9007199254740993L, FIRST, false);
        assertSearch(
                daily,
                List.of(daily(daily, FIRST, END, 1, 1, record)),
                project("9007199254740993", "member@example.invalid", FIRST, null, record));

        Settings spend = new Settings("spend", "spend");
        spend.start = "ignored-on-spend";
        assertSearch(
                spend,
                List.of(spend(spend, 1, 1, CYCLE, SPEND)),
                project("user_sample", "member@example.invalid", null, CYCLE, SPEND));

        Settings events = new Settings("events", "usage_events");
        String event =
                event(
                        FIRST,
                        ",\"chargedCents\":0,\"product\":\"cursor\",\"tokenUsage\":{\"totalCents\":0.001530}");
        assertSearch(
                events,
                List.of(events(events, FIRST, END, 1, 1, event)),
                project(null, null, FIRST, null, event));
    }

    @Test
    void usesDailyUserPagesEvenWhenTheyCarryManyRowsOrNone() throws Exception {
        Settings daily = new Settings("user-pages", "daily_usage");
        daily.size = 1;
        String first = dailyRow(5L, FIRST, true),
                nextDay = dailyRow(5L, FIRST + DAY, false),
                inactive = dailyRow(7L, FIRST, false);
        assertSearch(
                daily,
                List.of(
                        daily(daily, FIRST, END, 1, 3, first, nextDay),
                        daily(daily, FIRST, END, 2, 3),
                        daily(daily, FIRST, END, 3, 3, inactive)),
                project("5", "member@example.invalid", FIRST, null, first),
                project("5", "member@example.invalid", FIRST + DAY, null, nextDay),
                project("7", "member@example.invalid", FIRST, null, inactive));
    }

    @Test
    void keepsSameMillisecondAndIdenticalEventsAsDistinctRecords() throws Exception {
        Settings s = new Settings("identical-events", "usage_events");
        s.size = 2;
        String a = event(FIRST + 17, ",\"chargedCents\":0,\"serviceAccountId\":\"service\""),
                b =
                        event(
                                FIRST + 17,
                                ",\"chargedCents\":0.000247,\"product\":\"grok-bot\",\"future\":null");
        JsonNode row = project(null, null, FIRST + 17, null, a);
        assertSearch(
                s,
                List.of(events(s, FIRST, END, 1, 2, a, b), events(s, FIRST, END, 2, 2, a)),
                row,
                project(null, null, FIRST + 17, null, b),
                row);
    }

    @Test
    void cutsThirtyDayWindowsAtAdjacentInclusiveMilliseconds() throws Exception {
        Settings s = new Settings("window-boundary", "usage_events");
        s.end = "2024-01-31";
        long boundary = FIRST + 30 * DAY;
        long finish = boundary + DAY - 1;
        String left = event(boundary - 1, ",\"where\":\"left\""),
                right = event(boundary, ",\"where\":\"right\"");
        assertSearch(
                s,
                List.of(
                        events(s, FIRST, boundary - 1, 1, 1, left),
                        events(s, boundary, finish, 1, 1, right)),
                project(null, null, boundary - 1, null, left),
                project(null, null, boundary, null, right));
    }

    @Test
    void appliesOnlyTheOriginalReportLookbacksToACallerWatermark() throws Exception {
        long watermark = FIRST + 4 * DAY + 777;
        long upper = FIRST + 7 * DAY - 1;
        Settings daily = new Settings("daily-lookback", "daily_usage");
        daily.end = "2024-01-07";
        daily.watermark = watermark;
        long dailyStart = FIRST + 2 * DAY;
        String day = dailyRow(7L, dailyStart, true);
        assertSearch(
                daily,
                List.of(daily(daily, dailyStart, upper, 1, 1, day)),
                project("7", "member@example.invalid", dailyStart, null, day));

        Settings event = new Settings("event-lookback", "usage_events");
        event.end = "2024-01-07";
        event.watermark = watermark;
        long eventStart = watermark - DAY;
        String line = event(eventStart, ",\"model\":null");
        assertSearch(
                event,
                List.of(events(event, eventStart, upper, 1, 1, line)),
                project(null, null, eventStart, null, line));

        Settings clamped = new Settings("lookback-clamped", "daily_usage");
        clamped.watermark = FIRST + 100;
        assertSearch(clamped, List.of(daily(clamped, FIRST, END, 1, 0)));
    }

    @Test
    void usesSpendTotalsAcrossShortAndEmptyPagesWithoutDateParameters() throws Exception {
        Settings s = new Settings("spend-pages", "spend");
        s.size = 5;
        String second = SPEND.replace("user_sample", "user_other").replace("member@", "owner@");
        assertSearch(
                s,
                List.of(
                        spend(s, 1, 3, CYCLE, SPEND),
                        spend(s, 2, 3, CYCLE),
                        spend(s, 3, 3, CYCLE, second)),
                project("user_sample", "member@example.invalid", null, CYCLE, SPEND),
                project("user_other", "owner@example.invalid", null, CYCLE, second));
    }

    @Test
    void rejectsAPageFromADifferentBillingCycleBeforePublishingIt() throws Exception {
        Settings s = new Settings("cycle-changed", "spend");
        program(s.name, List.of(spend(s, 1, 2, CYCLE, SPEND), spend(s, 2, 2, CYCLE + DAY, SPEND)));
        assertSafeFailure(run(s), "subscription billing cycle changed while reading spend");
        consumed(s.name, 2);
    }

    @Test
    void rejectsTheWrongPaginationContractAndEchoBeforePublication() throws Exception {
        Settings daily = new Settings("wrong-daily-page", "daily_usage");
        ObjectNode wrongPage = daily(daily, FIRST, END, 1, 2, dailyRow(1L, FIRST, false));
        String data = wrongPage.path("response").textValue().replace("\"page\":1", "\"page\":2");
        fails(
                daily,
                List.of(wrongPage.put("response", data)),
                "response pagination does not match the requested page");

        Settings event = new Settings("wrong-event-pager", "usage_events");
        ObjectNode wrongCount = events(event, FIRST, END, 1, 1, event(FIRST, ""));
        String mismatch =
                wrongCount
                        .path("response")
                        .textValue()
                        .replace("\"hasNextPage\":false", "\"hasNextPage\":true");
        fails(
                event,
                List.of(wrongCount.put("response", mismatch)),
                "response pagination does not match the requested page");

        Settings spend = new Settings("missing-spend-pager", "spend");
        fails(
                spend,
                List.of(
                        post(
                                spend,
                                0,
                                0,
                                1,
                                "{\"teamMemberSpend\":[],\"subscriptionCycleStart\":"
                                        + CYCLE
                                        + "}")),
                "invalid totalPages");
    }

    @Test
    void checksReturnedPeriodsAndEpochValuesBeforePublishingAnyPrefix() throws Exception {
        Settings outside = new Settings("outside-range", "usage_events");
        fails(
                outside,
                List.of(events(outside, FIRST, END, 1, 1, event(FIRST, ""), event(END + 1, ""))),
                "row timestamp is outside the requested window");
        Settings period = new Settings("wrong-period", "daily_usage");
        ObjectNode changed = daily(period, FIRST, END, 1, 1, dailyRow(1L, FIRST, true));
        changed.put(
                "response",
                changed.path("response")
                        .textValue()
                        .replace("\"endDate\":" + END, "\"endDate\":" + (END - 1)));
        fails(period, List.of(changed), "response period does not match the requested window");
        Settings invalidTime = new Settings("bad-time", "usage_events");
        fails(
                invalidTime,
                List.of(events(invalidTime, FIRST, END, 1, 1, "{\"timestamp\":\"sometime\"}")),
                "invalid millisecond timestamp");
        Settings invalidId = new Settings("bad-encoded-id", "members");
        fails(invalidId, List.of(members("{\"id\":123}")), "invalid id");
    }

    @Test
    void validatesCredentialsAndDatedOptionsWithoutNetwork() throws Exception {
        Settings token = new Settings("invalid-token", "members");
        token.token = "crsr_unsafe:password";
        fails(token, List.of(), "token must be a nonblank visible ASCII API key without a colon");
        Settings badStart = new Settings("invalid-start", "daily_usage");
        badStart.start = "2024-02-30";
        fails(badStart, List.of(), "start_date must be a UTC date");
        Settings badEnd = new Settings("invalid-end", "usage_events");
        badEnd.end = "2023-12-31";
        fails(badEnd, List.of(), "end_date cannot precede start_date");
        Settings invalidSize = new Settings("invalid-size", "spend");
        invalidSize.size = 1001;
        fails(invalidSize, List.of(), "page_size is outside the permitted range");
        Settings watermark = new Settings("invalid-watermark", "daily_usage");
        watermark.watermark = -1;
        fails(watermark, List.of(), "previous_watermark_ms is outside the supported UTC range");
        Settings noWindow = new Settings("empty-range", "usage_events");
        noWindow.watermark = FIRST + 8 * DAY;
        assertSearch(noWindow, List.of());
    }

    @Test
    void chargesEmptyPagesAcrossWindowsAgainstTheFiniteBudget() throws Exception {
        Settings s = new Settings("empty-window-budget", "usage_events");
        s.end = "2024-01-31";
        s.pages = 1;
        fails(
                s,
                List.of(events(s, FIRST, FIRST + 30 * DAY - 1, 1, 0)),
                "max_pages exhausted before completing the report");
    }

    @Test
    void propagatesPermanentStatusWithNoCredentialOrPrivatePayload() throws Exception {
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("permanent-" + status, "spend");
            s.attempts = 3;
            fails(
                    s,
                    List.of(
                            spend(s, 1, 1, CYCLE)
                                    .put("status", status)
                                    .put("response", "{\"message\":\"private-provider-message\"}")),
                    "HTTP " + status);
        }
    }

    @Test
    void honorsAdminRetryAfterWithoutUsingCloudAgentResetHeaders() throws Exception {
        Settings s = new Settings("retry-delay", "usage_events");
        s.attempts = 2;
        assertSearch(
                s,
                List.of(
                        events(s, FIRST, END, 1, 0)
                                .put("status", 429)
                                .put("Retry-After", "1")
                                .put("X-RateLimit-Reset", "9999999999"),
                        events(s, FIRST, END, 1, 0)));
        delayAtLeast(s.name, 950);

        Settings bounded = new Settings("retry-budget", "daily_usage");
        bounded.attempts = 4;
        bounded.operation = 2500;
        fails(
                bounded,
                List.of(
                        daily(bounded, FIRST, END, 1, 0)
                                .put("status", 429)
                                .put("Retry-After", "60")),
                "retry delay exceeds request deadline");
    }

    @Test
    void safelyRepeatsTheSameReadOnlyPostAfterTransientFailure() throws Exception {
        Settings temporary = new Settings("temporary", "spend");
        temporary.attempts = 3;
        assertSearch(
                temporary,
                List.of(
                        spend(temporary, 1, 0, CYCLE).put("mode", "disconnect"),
                        spend(temporary, 1, 0, CYCLE).put("status", 503),
                        spend(temporary, 1, 0, CYCLE)));

        Settings exhausted = new Settings("exhausted", "members");
        exhausted.attempts = 2;
        fails(
                exhausted,
                List.of(members().put("status", 500), members().put("status", 500)),
                "retry limit reached after HTTP 500");
    }

    @Test
    void acceptsGzipAndBoundsWireExpandedAndMalformedReads() throws Exception {
        Settings gzip = new Settings("gzip", "members");
        assertSearch(
                gzip,
                List.of(members(MEMBER).put("mode", "gzip")),
                project("user_sample", "member@example.invalid", null, null, MEMBER));
        for (String mode : List.of("gzip", "json")) {
            Settings s = new Settings("body-limit-" + mode, "members");
            s.bytes = 1024;
            String large = "{\"id\":\"large\",\"padding\":\"" + "x".repeat(5000) + "\"}";
            fails(
                    s,
                    List.of(members(large).put("mode", mode)),
                    "response exceeds max_response_bytes");
        }
        List<String> bad =
                List.of(
                        "[]",
                        "{}",
                        "{\"teamMembers\":[]} {}",
                        "{\"teamMembers\":[],\"teamMembers\":[]}",
                        "{",
                        "{\"teamMembers\":[{\"id\":\"bad\",\"v\":\"_\"}]}");
        for (int i = 0; i < bad.size(); i++) {
            Settings s = new Settings("shape-" + i, "members");
            ObjectNode response = members().put("response", bad.get(i));
            String reason =
                    i == 0
                            ? "response must be a root JSON object"
                            : i == 1
                                    ? "response must contain the teamMembers array"
                                    : "invalid JSON response";
            if (i == 5) {
                byte[] payload = bad.get(i).getBytes(StandardCharsets.UTF_8);
                int offset = bad.get(i).indexOf('_');
                payload[offset] = (byte) 0xff;
                response.put("bytes", Base64.getEncoder().encodeToString(payload));
                reason = "response is not valid UTF-8 JSON";
            }
            fails(s, List.of(response), reason);
        }
    }

    @Test
    void verifiesTlsTrustAndHostAndRejectsRedirectBeforeCredForwarding() throws Exception {
        Settings untrusted = new Settings("untrusted", "members");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS or TLS exchange failed");

        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-host", "members");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS or TLS exchange failed");

        selectIdentity("trusted");
        Settings redirect = new Settings("redirect", "members");
        fails(redirect, List.of(members().put("status", 302).put("mode", "redirect")), "HTTP 302");
    }

    @Test
    void closesContinuousBodyReadsOnDeadlineOrRealCancellation() throws Exception {
        Settings deadline = new Settings("deadline", "members");
        deadline.request = 2000;
        deadline.operation = 3000;
        fails(deadline, List.of(members().put("mode", "trickle")), "request deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));

        Settings cancel = new Settings("cancel", "spend");
        program(cancel.name, List.of(spend(cancel, 1, 1, CYCLE, SPEND).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(cancel.file(), id, cancel.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancel.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancel.name + ".disconnect"));
            consumed(cancel.name, 1);
            assertRows(cancel.name, List.of());
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void resumesThePendingUserPageWithoutReplayingThePriorDailyPage() throws Exception {
        Settings s = new Settings("page-savepoint", "daily_usage");
        String prior = dailyRow(1L, FIRST, false), pending = dailyRow(2L, FIRST + DAY, true);
        JsonNode priorRow = project("1", "member@example.invalid", FIRST, null, prior);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                daily(s, FIRST, END, 1, 2, prior),
                                daily(s, FIRST, END, 2, 2, pending).put("mode", "partial")));
        assertRows(s.name, List.of(priorRow));
        program("page-restored", List.of(daily(s, FIRST, END, 2, 2, pending)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("page-restored", 1);
        assertRows(
                s.name,
                List.of(
                        priorRow,
                        project("2", "member@example.invalid", FIRST + DAY, null, pending)));
    }

    @Test
    void restoresTheFrozenNextWindowWithoutFetchingThePriorWindow() throws Exception {
        Settings s = new Settings("window-savepoint", "usage_events");
        s.end = "2024-01-31";
        long next = FIRST + 30 * DAY;
        long end = next + DAY - 1;
        String prior = event(next - 1, ",\"side\":\"prior\""),
                pending = event(next, ",\"side\":\"pending\"");
        JsonNode left = project(null, null, next - 1, null, prior);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                events(s, FIRST, next - 1, 1, 1, prior),
                                events(s, next, end, 1, 1, pending).put("mode", "partial")));
        assertRows(s.name, List.of(left));
        program("window-restored", List.of(events(s, next, end, 1, 1, pending)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("window-restored", 1);
        assertRows(s.name, List.of(left, project(null, null, next, null, pending)));
    }

    @Test
    void preservesTheSubscriptionCycleAcrossAnActualSavepoint() throws Exception {
        for (boolean rollover : List.of(false, true)) {
            Settings s = new Settings("cycle-savepoint-" + rollover, "spend");
            String next = SPEND.replace("user_sample", "user_second");
            JsonNode accepted =
                    project("user_sample", "member@example.invalid", null, CYCLE, SPEND);
            String id =
                    saveBlocked(
                            s,
                            List.of(
                                    spend(s, 1, 2, CYCLE, SPEND),
                                    spend(s, 2, 2, CYCLE, next).put("mode", "partial")));
            assertRows(s.name, List.of(accepted));
            String restored = s.name + "-restored";
            program(restored, List.of(spend(s, 2, 2, rollover ? CYCLE + DAY : CYCLE, next)));
            Container.ExecResult result = engine.restoreJob(s.file(), id, s.variables());
            if (rollover) {
                assertSafeFailure(result, "subscription billing cycle changed");
                assertRows(s.name, List.of(accepted));
            } else {
                success(result);
                assertRows(
                        s.name,
                        List.of(
                                accepted,
                                project(
                                        "user_second",
                                        "member@example.invalid",
                                        null,
                                        CYCLE,
                                        next)));
            }
            consumed(restored, 1);
        }
    }

    @Test
    void restoresACompletedSourceWithoutAnyHttpOrRepeatedRows() throws Exception {
        Settings s = new Settings("terminal", "members");
        List<JsonNode> wanted =
                List.of(project("user_sample", "member@example.invalid", null, null, MEMBER));
        program(s.name, List.of(members(MEMBER)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/cursor-terminal.conf", id, s.variables()));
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
                tasks.submit(() -> engine.restoreJob("/cursor-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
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
    void verifiesExactPackagedPrefixAndSuffixAtThePublicationBoundary() throws Exception {
        Settings s = new Settings("probe", "usage_events");
        s.size = 40;
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            rows.add(event(FIRST + i, ",\"seq\":" + i + ",\"tag\":\"synthetic-event\""));
        }
        for (String mode : List.of("resume", "changed-prefix", "changed-order", "changed-suffix")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-order")) {
                Collections.swap(replay, 0, 1);
            } else if (mode.startsWith("changed")) {
                int index = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(index, replay.get(index).replace("synthetic-event", "changed"));
            }
            String name = "probe-" + mode;
            program(
                    name,
                    List.of(
                            events(s, FIRST, END, 1, 1, rows.toArray(new String[0])),
                            events(s, FIRST, END, 1, 1, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 2);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static ObjectNode members(String... rows) {
        return JSON.createObjectNode()
                .put("method", "GET")
                .put("path", "/teams/members")
                .put("response", "{\"teamMembers\":" + array(rows) + "}");
    }

    private static ObjectNode daily(
            Settings s, long start, long end, int page, int pages, String... rows) {
        return post(
                s,
                start,
                end,
                page,
                "{\"data\":"
                        + array(rows)
                        + ",\"period\":"
                        + period(start, end)
                        + ",\"pagination\":{\"page\":"
                        + page
                        + ",\"pageSize\":"
                        + s.size
                        + ",\"totalUsers\":18,\"totalPages\":"
                        + pages
                        + ",\"hasNextPage\":"
                        + (page < pages)
                        + "}}");
    }

    private static ObjectNode events(
            Settings s, long start, long end, int page, int pages, String... rows) {
        return post(
                s,
                start,
                end,
                page,
                "{\"usageEvents\":"
                        + array(rows)
                        + ",\"period\":"
                        + period(start, end)
                        + ",\"totalUsageEventsCount\":56,\"pagination\":{\"currentPage\":"
                        + page
                        + ",\"pageSize\":"
                        + s.size
                        + ",\"numPages\":"
                        + pages
                        + ",\"hasNextPage\":"
                        + (page < pages)
                        + "}}");
    }

    private static ObjectNode spend(Settings s, int page, int pages, long cycle, String... rows) {
        return post(
                s,
                0,
                0,
                page,
                "{\"teamMemberSpend\":"
                        + array(rows)
                        + ",\"totalPages\":"
                        + pages
                        + ",\"totalMembers\":15,\"subscriptionCycleStart\":"
                        + cycle
                        + "}");
    }

    private static ObjectNode post(Settings s, long start, long end, int page, String response) {
        String path;
        switch (s.resource) {
            case "daily_usage":
                path = "/teams/daily-usage-data";
                break;
            case "usage_events":
                path = "/teams/filtered-usage-events";
                break;
            case "spend":
                path = "/teams/spend";
                break;
            default:
                throw new AssertionError("unexpected fixture endpoint");
        }
        ObjectNode step =
                JSON.createObjectNode()
                        .put("method", "POST")
                        .put("path", path)
                        .put("response", response);
        ObjectNode body = step.putObject("body").put("page", page).put("pageSize", s.size);
        if (!s.resource.equals("spend")) {
            body.put("startDate", start).put("endDate", end);
        }
        return step;
    }

    private static String period(long start, long end) {
        return "{\"startDate\":" + start + ",\"endDate\":" + end + "}";
    }

    private static String array(String... rows) {
        return "[" + String.join(",", rows) + "]";
    }

    private static String dailyRow(long id, long date, boolean active) {
        return "{\"userId\":"
                + id
                + ",\"date\":"
                + date
                + ",\"email\":\"member@example.invalid\",\"isActive\":"
                + active
                + ",\"unknown\":null}";
    }

    private static String event(long time, String extra) {
        return "{\"timestamp\":\"" + time + "\"" + extra + "}";
    }

    private static ObjectNode project(
            String id, String email, Long timestamp, Long cycle, String raw) throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("entity_id", id)
                        .put("user_email", email)
                        .put("timestamp_ms", timestamp)
                        .put("subscription_cycle_start_ms", cycle);
        row.set("data", JSON.readTree(raw));
        return row;
    }

    private void assertSearch(Settings s, List<ObjectNode> steps, JsonNode... records)
            throws Exception {
        program(s.name, steps);
        success(run(s));
        consumed(s.name, steps.size());
        assertRows(s.name, List.of(records));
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
            assertTrue(parsed.isObject() && parsed.size() == 5, line);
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
        assertFalse(output.contains(CursorPeer.SECRET), "token leaked");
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
                                CursorPeer.PASSWORD,
                                "-keypass",
                                CursorPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CursorPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/cursor-peer/" + name + ".pem";
    }

    /**
     * Configures one team report and its synthetic Team Admin key.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name, resource;
        String token = CursorPeer.SECRET, trust = CursorIT.trust, config = "/cursor.conf";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int pages = 10000, size = 100;
        String start = "2024-01-01", end = "2024-01-02";
        long watermark = 0;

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
                "api.token=" + token,
                "api.certificate=" + trust,
                "api.read_timeout=" + request,
                "api.deadline=" + operation,
                "api.attempts=" + attempts,
                "api.bytes=" + bytes,
                "api.pages=" + pages,
                "api.size=" + size,
                "api.start=" + start,
                "api.end=" + end,
                "api.watermark=" + watermark
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/cursor-peer";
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
            container.withExtraHost(CursorPeer.HOST, "127.0.0.1");
            container.withExtraHost("cursor-trap.invalid", "127.0.0.1");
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
                stage(container, CursorPeer.class);
                stage(container, CursorRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Cursor fixture", failure);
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
                    CursorPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/cursor.conf",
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
                    CursorRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/cursor-" + name;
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
