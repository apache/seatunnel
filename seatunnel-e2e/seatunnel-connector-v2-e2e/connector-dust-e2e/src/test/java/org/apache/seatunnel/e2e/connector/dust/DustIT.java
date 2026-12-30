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
package org.apache.seatunnel.e2e.connector.dust;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dust.DustRecoveryProbe;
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
 * Verifies native Dust analytics exports through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>An independent TLS peer checks export targets, date ranges and regional credentials. A
 * transactional sink verifies exact output and job recovery.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DustIT extends TestSuiteBase {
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
        trust = identity("trusted", DustPeer.HOST + ",dns:" + DustPeer.EU_HOST);
        wrongTrust = identity("untrusted", DustPeer.HOST);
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

    private static final String WORKSPACE = "ws1";
    private static final String DAY = "2024-02-29";
    private static final String NEXT = "2024-03-01";
    private static final String AFTER = "2024-03-02";
    private static final String USAGE = "usage_metrics";
    private static final String AGENTS = "agents";
    private static final String MESSAGES = "messages";

    @Test
    void readsAllEightExactRegionalExportsThroughZeta() throws Exception {
        String huge = "12345678901234567890123456789.0100";
        String[][] matrix = {
            {USAGE, DAY, "{\"date\":\"" + DAY + "\",\"messages\":4,\"credits\":" + huge + "}"},
            {
                "active_users",
                DAY,
                "{\"date\":\"" + DAY + "\",\"daily\":2,\"weekly\":null,\"monthly\":7}"
            },
            {
                "source",
                "slack",
                "{\"date\":\"" + DAY + "\",\"source\":\"slack\",\"messageCount\":24}"
            },
            {
                "tool_usage",
                "server__Ω",
                "{\"date\":\"" + DAY + "\",\"toolName\":\"server__Ω\",\"executions\":3}"
            },
            {
                "skill_usage",
                "Préparer",
                "{\"date\":\"" + DAY + "\",\"skillName\":\"Préparer\",\"uniqueUsers\":null}"
            },
            {
                AGENTS,
                "agent-1",
                "{\"agentId\":\"agent-1\",\"credits\":" + huge + ",\"modelId\":null}"
            },
            {"users", "user-1", "{\"userId\":\"user-1\",\"groups\":null,\"messageCount\":4}"},
            {
                MESSAGES,
                "message-1",
                "{\"messageId\":\"message-1\",\"createdAt\":\""
                        + DAY
                        + " 00:00:00.123456\",\"credits\":null,\"skills\":[\"Ω\"]}"
            }
        };
        for (int i = 0; i < matrix.length; i++) {
            String resource = matrix[i][0], id = matrix[i][1], raw = matrix[i][2];
            boolean aggregate = AGENTS.equals(resource);
            Settings s = new Settings("catalog-" + i, resource);
            s.end = NEXT;
            if (i % 2 == 1) {
                s.region = "eu";
                s.workspace = "org_unit-9";
            }
            List<ObjectNode> steps = new ArrayList<>();
            steps.add(export(s, DAY, aggregate ? NEXT : DAY, array(raw)));
            if (!aggregate) {
                steps.add(export(s, NEXT, NEXT, "[]"));
            }
            if ("users".equals(resource)) {
                raw = raw.substring(0, raw.length() - 1) + ",\"snapshot_date\":\"" + DAY + "\"}";
            }
            assertSearch(s, steps, project(id, aggregate ? null : DAY, raw));
        }
    }

    @Test
    void scansEveryInclusiveDayAndKeepsDuplicateNativeRows() throws Exception {
        Settings s = new Settings("sparse-days", USAGE);
        s.start = "2024-02-28";
        s.end = NEXT;
        String first = daily(s.start, 1), last = daily(NEXT, 3);
        JsonNode firstRow = project(s.start, s.start, first);
        assertSearch(
                s,
                List.of(
                        export(s, s.start, s.start, array(first, first)),
                        export(s, DAY, DAY, "[]")
                                .put("Link", "<https://dust-trap.invalid>; rel=\"next\""),
                        export(s, NEXT, NEXT, array(last))),
                firstRow,
                firstRow,
                project(NEXT, NEXT, last));
        List<String> times = engine.lines(s.name + ".times");
        assertTrue(Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= 1000);
        assertTrue(Long.parseLong(times.get(2)) - Long.parseLong(times.get(1)) >= 1000);
    }

    @Test
    void normalizesAllSupportedMessageTimeShapesToTheRequestedUtcDay() throws Exception {
        Settings s = new Settings("message-times", MESSAGES);
        String dayOnly = message("date", DAY);
        String offset = message("offset", "2024-03-01T00:00:00.000001+01:00");
        String iso = message("iso", DAY + "T23:59:59Z");
        String original = message("original", DAY + " 00:00:00");
        assertSearch(
                s,
                List.of(export(s, DAY, DAY, array(dayOnly, offset, iso, original))),
                project("date", DAY, dayOnly),
                project("offset", DAY, offset),
                project("iso", DAY, iso),
                project("original", DAY, original));
    }

    @Test
    void keepsTheSameUserInTwoDifferentDailySnapshots() throws Exception {
        Settings s = new Settings("user-two-days", "users");
        s.end = NEXT;
        String raw = "{\"userId\":\"same\",\"lastLogin\":null}";
        String next =
                "{\"userId\":\"same\",\"snapshot_date\":\"" + NEXT + "\",\"lastLogin\":\"未知\"}";
        assertSearch(
                s,
                List.of(export(s, DAY, DAY, array(raw)), export(s, NEXT, NEXT, array(next))),
                project(
                        "same",
                        DAY,
                        "{\"userId\":\"same\",\"lastLogin\":null,\"snapshot_date\":\""
                                + DAY
                                + "\"}"),
                project("same", NEXT, next));
    }

    @Test
    void rejectsWrongDateInvalidIdentityAndMalformedRowsBeforePublishingAny() throws Exception {
        Settings s = new Settings("wrong-day", USAGE);
        fails(
                s,
                List.of(export(s, DAY, DAY, array(daily(DAY, 8), daily(NEXT, 9)))),
                "does not belong to the requested UTC day");
        Settings invalid = new Settings("wrong-id", "tool_usage");
        fails(
                invalid,
                List.of(
                        export(
                                invalid,
                                DAY,
                                DAY,
                                array("{\"date\":\"" + DAY + "\",\"toolName\":5}"))),
                "invalid resource identity");
        Settings invalidDay = new Settings("message-crossed", MESSAGES);
        fails(
                invalidDay,
                List.of(
                        export(
                                invalidDay,
                                DAY,
                                DAY,
                                array(message("crossed", DAY + "T23:59:59-07:00")))),
                "does not belong to the requested UTC day");
        Settings badTime = new Settings("message-bad-time", MESSAGES);
        fails(
                badTime,
                List.of(export(badTime, DAY, DAY, array(message("bad-time", "bad")))),
                "invalid createdAt timestamp");
        Settings malformed = new Settings("nonobject", AGENTS);
        fails(malformed, List.of(export(malformed, DAY, DAY, "[\"x\"]")), "non-object row");
        Settings user = new Settings("snapshot-conflict", "users");
        fails(
                user,
                List.of(
                        export(
                                user,
                                DAY,
                                DAY,
                                array("{\"userId\":\"same\",\"snapshot_date\":\"" + NEXT + "\"}"))),
                "conflicts with its snapshot date");
    }

    @Test
    void appliesLimitsToAWholeUnpagedResponseAndToTheRequestedRange() throws Exception {
        Settings s = new Settings("row-limit", AGENTS);
        s.rows = 1;
        fails(
                s,
                List.of(export(s, DAY, DAY, array(agent("one"), agent("two")))),
                "max_rows_per_export");
        Settings days = new Settings("days-limit", USAGE);
        days.end = NEXT;
        days.days = 1;
        fails(days, List.of(), "date range exceeds max_days");
        Settings exact = new Settings("at-limit", AGENTS);
        exact.rows = 1;
        exact.days = 2;
        exact.end = NEXT;
        String a = agent("one");
        assertSearch(exact, List.of(export(exact, DAY, NEXT, array(a))), project("one", null, a));
    }

    @Test
    void refusesInvalidOptionsAndSkipsADefaultWindowBeforeItsStart() throws Exception {
        Settings badWorkspace = new Settings("workspace-invalid", USAGE);
        badWorkspace.workspace = "org/../../export";
        fails(badWorkspace, List.of(), "workspace_id must be");
        Settings region = new Settings("invalid-region", USAGE);
        region.region = "other";
        fails(region, List.of(), "region must be us or eu");
        Settings unsupported = new Settings("resource-invalid", "feedback");
        fails(unsupported, List.of(), "resource is not a supported analytics table");
        Settings noToken = new Settings("empty-token", AGENTS);
        noToken.token = "";
        fails(noToken, List.of(), "token must be");
        Settings date = new Settings("invalid-leap", USAGE);
        date.start = "2023-02-29";
        fails(date, List.of(), "start_date must be YYYY-MM-DD");
        Settings backwards = new Settings("backwards", USAGE);
        backwards.end = "2024-02-28";
        fails(backwards, List.of(), "end_date precedes start_date");
        Settings future = new Settings("future", USAGE);
        future.start = "2099-01-01";
        future.config = "/dust-no-end.conf";
        assertSearch(future, List.of());
    }

    @Test
    void honorsBothRetryAfterFormatsAndTheRequestDeadline() throws Exception {
        Settings s = new Settings("retry", AGENTS);
        s.attempts = 3;
        assertSearch(
                s,
                List.of(
                        export(s, DAY, DAY, "").put("status", 429).put("Retry-After", "1"),
                        export(s, DAY, DAY, "")
                                .put("status", 429)
                                .put("retry_after_date_seconds", 3),
                        export(s, DAY, DAY, "[]")));
        delayAtLeast(s.name, 900L);
        List<String> times = engine.lines(s.name + ".times");
        assertTrue(Long.parseLong(times.get(2)) - Long.parseLong(times.get(1)) >= 1700);
        Settings over = new Settings("over-budget", AGENTS);
        over.attempts = 2;
        over.operation = 2000;
        fails(
                over,
                List.of(export(over, DAY, DAY, "").put("status", 429).put("Retry-After", "90")),
                "retry delay exceeds request deadline");
    }

    @Test
    void retriesOnlyBoundedReadsAndKeepsPermanentErrorsPrivate() throws Exception {
        Settings retry = new Settings("unavailable", AGENTS);
        retry.attempts = 2;
        String a = agent("after-503");
        assertSearch(
                retry,
                List.of(
                        export(retry, DAY, DAY, "").put("status", 503),
                        export(retry, DAY, DAY, array(a))),
                project("after-503", null, a));
        Settings exhausted = new Settings("exhausted", AGENTS);
        exhausted.attempts = 2;
        fails(
                exhausted,
                List.of(
                        export(exhausted, DAY, DAY, "").put("status", 502),
                        export(exhausted, DAY, DAY, "").put("status", 502)),
                "HTTP 502");
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("status-" + status, USAGE);
            s.attempts = 3;
            fails(
                    s,
                    List.of(export(s, DAY, DAY, "private-provider-message").put("status", status)),
                    "HTTP " + status);
        }
    }

    @Test
    void verifiesTlsTrustAndHostnameAndNeverFollowsRedirects() throws Exception {
        Settings s = new Settings("wrong-anchor", AGENTS);
        s.trust = wrongTrust;
        fails(s, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name", AGENTS);
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("trusted");
        Settings redirect = new Settings("redirect", AGENTS);
        fails(
                redirect,
                List.of(export(redirect, DAY, DAY, "").put("status", 307).put("mode", "redirect")),
                "HTTP 307");
    }

    @Test
    void boundsWireAndExpandedBytesAndPreservesValidGzip() throws Exception {
        Settings s = new Settings("gzip", AGENTS);
        String exact = agent("gzip-id");
        assertSearch(
                s,
                List.of(export(s, DAY, DAY, array(exact)).put("mode", "gzip")),
                project("gzip-id", null, exact));
        for (String mode : List.of("plain", "gzip")) {
            Settings large = new Settings("oversized-" + mode, AGENTS);
            large.bytes = 1024;
            fails(
                    large,
                    List.of(
                            export(large, DAY, DAY, array(agent("a".repeat(2100))))
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        Settings coding = new Settings("wrong-coding", AGENTS);
        fails(
                coding,
                List.of(export(coding, DAY, DAY, "[]").put("encoding", "br")),
                "unsupported Content-Encoding");
    }

    @Test
    void rejectsMalformedUtf8DuplicateKeysAndNonArraySuccesses() throws Exception {
        Settings root = new Settings("wrong-root", AGENTS);
        fails(root, List.of(export(root, DAY, DAY, "{\"data\":[]}")), "root JSON array");
        Settings duplicate = new Settings("duplicate-json", AGENTS);
        fails(
                duplicate,
                List.of(export(duplicate, DAY, DAY, "[{\"agentId\":\"x\",\"agentId\":\"y\"}]")),
                "invalid JSON response");
        Settings trailing = new Settings("trailing-json", AGENTS);
        fails(trailing, List.of(export(trailing, DAY, DAY, "[] []")), "invalid JSON response");
        Settings utf8 = new Settings("bad-utf8", AGENTS);
        fails(
                utf8,
                List.of(
                        export(utf8, DAY, DAY, "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "not valid UTF-8 JSON");
    }

    @Test
    void stopsContinuousReadsOnTheDeadlineOrRealCancellation() throws Exception {
        Settings deadline = new Settings("deadline", AGENTS);
        deadline.request = 2000;
        deadline.operation = 3000;
        fails(
                deadline,
                List.of(export(deadline, DAY, DAY, "[]").put("mode", "trickle")),
                "request deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));

        Settings cancel = new Settings("cancel", AGENTS);
        program(cancel.name, List.of(export(cancel, DAY, DAY, "[]").put("mode", "trickle")));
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
    void restoresTheNextUncommittedDayFromARealZetaSavepoint() throws Exception {
        Settings s = new Settings("resume-day", USAGE);
        s.end = AFTER;
        String first = daily(DAY, 7), last = daily(AFTER, 8);
        JsonNode firstRow = project(DAY, DAY, first);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                export(s, DAY, DAY, array(first)),
                                export(s, NEXT, NEXT, "[]").put("mode", "partial")));
        assertRows(s.name, List.of(firstRow));
        program(
                "resume-tail",
                List.of(export(s, NEXT, NEXT, "[]"), export(s, AFTER, AFTER, array(last))));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("resume-tail", 2);
        assertRows(s.name, List.of(firstRow, project(AFTER, AFTER, last)));
    }

    @Test
    void restoresTerminalAggregateWithoutAnyNewApiRequest() throws Exception {
        Settings s = new Settings("terminal", AGENTS);
        s.end = NEXT;
        String a = agent("terminal");
        List<JsonNode> wanted = List.of(project("terminal", null, a));
        program(s.name, List.of(export(s, DAY, NEXT, array(a))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/dust-terminal.conf", id, s.variables()));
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
        program("terminal-resume", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob("/dust-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
            consumed("terminal-resume", 0);
            assertRows(s.name, wanted);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesExactAggregateReplayAndRejectsChangedRowsOrOrder() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            rows.add(agent("agent-" + i));
        }
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-order",
                        "changed-suffix",
                        "changed-length")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-order")) {
                Collections.swap(replay, 0, 1);
            } else if (mode.equals("changed-length")) {
                replay.remove(32);
            } else if (mode.equals("changed-prefix") || mode.equals("changed-suffix")) {
                int index = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(index, replay.get(index).replace("probe", "changed"));
            }
            String name = "probe-" + mode;
            Settings s = new Settings(name, AGENTS);
            program(
                    name,
                    List.of(
                            export(s, DAY, NEXT, array(rows.toArray(new String[0]))),
                            export(s, DAY, NEXT, array(replay.toArray(new String[0])))));
            success(engine.probe(mode));
            consumed(name, 2);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static ObjectNode export(Settings s, String start, String end, String response) {
        String target =
                "/api/v1/w/"
                        + s.workspace
                        + "/analytics/export?table="
                        + s.resource
                        + "&format=json&startDate="
                        + start
                        + "&endDate="
                        + end;
        return get(target, response)
                .put("host", s.region.equals("eu") ? DustPeer.EU_HOST : DustPeer.HOST);
    }

    private static String daily(String date, int count) {
        return "{\"date\":\"" + date + "\",\"messages\":" + count + "}";
    }

    private static String message(String id, String time) {
        return "{\"messageId\":\"" + id + "\",\"createdAt\":\"" + time + "\",\"userEmail\":null}";
    }

    private static String agent(String id) {
        return "{\"agentId\":\"" + id + "\",\"name\":\"probe Ω\",\"credits\":null}";
    }

    private static ObjectNode get(String target, String response) {
        return JSON.createObjectNode().put("target", target).put("response", response);
    }

    private static String array(String... rows) {
        return "[" + String.join(",", rows) + "]";
    }

    private static ObjectNode project(String id, String date, String raw) throws IOException {
        ObjectNode row = JSON.createObjectNode().put("entity_id", id).put("event_date", date);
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
        assertFalse(output.contains(DustPeer.SECRET), "token leaked");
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
                                DustPeer.PASSWORD,
                                "-keypass",
                                DustPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DustPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/dust-peer/" + name + ".pem";
    }

    /**
     * Configures one export and its finite read options.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name, resource;
        String token = DustPeer.SECRET, trust = DustIT.trust;
        String start = DAY, end = DAY, workspace = WORKSPACE, region = "us";
        String config = "/dust.conf";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int days = 3660, rows = 50000;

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
                "api.start=" + start,
                "api.end=" + end,
                "api.certificate=" + trust,
                "api.read_timeout=" + request,
                "api.deadline=" + operation,
                "api.attempts=" + attempts,
                "api.bytes=" + bytes,
                "api.workspace=" + workspace,
                "api.region=" + region,
                "api.days=" + days,
                "api.rows=" + rows
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/dust-peer";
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
            container.withExtraHost(DustPeer.HOST, "127.0.0.1");
            container.withExtraHost(DustPeer.EU_HOST, "127.0.0.1");
            container.withExtraHost("dust-trap.invalid", "127.0.0.1");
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
                stage(container, DustPeer.class);
                stage(container, DustRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Dust fixture", failure);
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
                    DustPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/dust.conf",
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
                    DustRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/dust-" + name;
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
