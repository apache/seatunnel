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
package org.apache.seatunnel.e2e.connector.devinai;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.devinai.DevinAIRecoveryProbe;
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
 * Verifies Devin v3 organization resources through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures validate each native request, response envelope, time window and session
 * parent alongside a transactional sink.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DevinAIIT extends TestSuiteBase {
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
        trust = identity("trusted", DevinAIPeer.HOST);
        wrongTrust = identity("untrusted", DevinAIPeer.HOST);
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

    private static final String ROOT = "/v3/organizations/org-fixture";
    private static final long START = 1704067200L;

    @Test
    void readsEveryNativeResourceWithOneStableSchema() throws Exception {
        String session = session("abc123", START);
        String insights =
                session.replace(
                        "}",
                        ",\"num_user_messages\":2,\"num_devin_messages\":3,\"session_size\":\"small\",\"analysis\":null}");
        String discussion = message(0);
        String playbook =
                "{\"playbook_id\":\"pb-1\",\"title\":\"ETL\",\"body\":\"Documentation\",\"macro\":null,"
                        + "\"created_by\":\"u1\",\"updated_by\":\"u2\",\"access_type\":\"organization\","
                        + "\"org_id\":\"org-fixture\",\"created_at\":"
                        + START
                        + ",\"updated_at\":"
                        + START
                        + "}";
        String secret =
                "{\"secret_id\":\"secret-1\",\"key\":null,\"note\":\"fixture metadata\","
                        + "\"is_sensitive\":true,\"created_by\":\"u1\",\"created_at\":"
                        + START
                        + ",\"secret_type\":\"general\",\"access_type\":\"organization\","
                        + "\"updated_at\":null,\"updated_by\":null}";
        String knowledge =
                "{\"note_id\":\"note-1\",\"folder_id\":null,\"folder_path\":\"/ops\","
                        + "\"name\":\"Runbook\",\"body\":\"文档\",\"trigger\":\"\",\"is_enabled\":true,"
                        + "\"created_at\":"
                        + START
                        + ",\"updated_at\":"
                        + START
                        + ",\"access_type\":\"organization\","
                        + "\"org_id\":\"org-fixture\",\"macro\":null,\"pinned_repo\":null}";
        assertSearch(
                new Settings("sessions", "sessions"),
                List.of(get("/sessions?first=100", page(null, session))),
                project("abc123", null, START, session));
        assertSearch(
                new Settings("insights", "sessions_insights"),
                List.of(get("/sessions/insights?first=100", page(null, insights))),
                project("abc123", null, START, insights));
        assertSearch(
                new Settings("messages", "session_messages"),
                List.of(
                        get("/sessions?first=100", page(null, session)),
                        get("/sessions/devin-abc123/messages?first=100", page(null, discussion))),
                project("event-0", "abc123", START, discussion));
        assertSearch(
                new Settings("playbooks", "playbooks"),
                List.of(get("/playbooks?first=100", page(null, playbook))),
                project("pb-1", null, START, playbook));
        assertSearch(
                new Settings("secrets", "secrets"),
                List.of(get("/secrets?first=100", page(null, secret))),
                project("secret-1", null, START, secret));
        assertSearch(
                new Settings("knowledge", "knowledge_notes"),
                List.of(get("/knowledge/notes?first=100", page(null, knowledge))),
                project("note-1", null, START, knowledge));
    }

    @Test
    void protectsSecretMetadataEvenWhenTheProviderAddsValueFields() throws Exception {
        String allowed = "{\"secret_id\":\"secret-1\",\"created_at\":" + START + ",\"note\":null}";
        String decorated =
                allowed.substring(0, allowed.length() - 1)
                        + ",\"value\":\"secret value\",\"password\":\"example\",\"unknown\":{\"token\":\"example\"}}";
        assertSearch(
                new Settings("secret-properties", "secrets"),
                List.of(get("/secrets?first=100", page(null, decorated))),
                project("secret-1", null, START, allowed));
        String malformed = allowed.replace("null", "{\"value\":\"private-provider-message\"}");
        fails(
                new Settings("secret-nonscalar", "secrets"),
                List.of(get("/secrets?first=100", page(null, malformed))),
                "invalid secret metadata");
    }

    @Test
    void honorsInclusiveSecondBoundaryAndDoesNotFilterMessagesByTheirDate() throws Exception {
        Settings visible = new Settings("date-bound", "sessions");
        visible.start = "2024-01-01T01:00:00+01:00";
        String old = session("old", START - 1), exact = session("new", START);
        assertSearch(
                visible,
                List.of(
                        get(
                                "/sessions?first=100&created_after=" + (START - 1),
                                page(null, old, exact))),
                project("new", null, START, exact));

        Settings insights = new Settings("date-fraction", "sessions_insights");
        insights.start = "2024-01-01T00:00:00.001Z";
        String kept =
                "{\"session_id\":\"next\",\"created_at\":"
                        + (START + 1)
                        + ",\"num_user_messages\":3,\"num_devin_messages\":2,\"session_size\":\"medium\"}";
        assertSearch(
                insights,
                List.of(
                        get(
                                "/sessions/insights?first=100&created_after=" + START,
                                page(null, exact, kept))),
                project("next", null, START + 1, kept));

        Settings nested = new Settings("parent-date", "session_messages");
        nested.start = "2024-01-01T00:00:00Z";
        String early =
                "{\"event_id\":\"msg\",\"created_at\":"
                        + (START - 1)
                        + ",\"message\":\"previous text\",\"source\":\"user\"}";
        assertSearch(
                nested,
                List.of(
                        get(
                                "/sessions?first=100&created_after=" + (START - 1),
                                page(null, old, exact)),
                        get("/sessions/devin-new/messages?first=100", page(null, early))),
                project("msg", "new", START - 1, early));
    }

    @Test
    void readsPaginatedParentsAndMoreThanOneHundredMessagesWithOpaqueCursors() throws Exception {
        List<JsonNode> expected = new ArrayList<>();
        List<String> first = new ArrayList<>();
        for (int i = 0; i <= 100; i++) {
            String message = message(i);
            if (i < 100) {
                first.add(message);
            }
            expected.add(project("event-" + i, "devin-a", START + i, message));
        }
        Settings s = new Settings("nested-cursor", "session_messages");
        assertSearch(
                s,
                List.of(
                        get("/sessions?first=100", page("parent/+", session("devin-a", START))),
                        get(
                                "/sessions/devin-a/messages?first=100",
                                page("α +/?", first.toArray(new String[0]))),
                        get(
                                "/sessions/devin-a/messages?first=100&after=%CE%B1+%2B%2F%3F",
                                page(null, message(100))),
                        get(
                                "/sessions?first=100&after=parent%2F%2B",
                                page(null, session("b", START))),
                        get("/sessions/devin-b/messages?first=100", page(null))),
                expected.toArray(new JsonNode[0]));
    }

    @Test
    void preservesDuplicatesAndIgnoresOptionalTotalsOrForeignLinks() throws Exception {
        Settings s = new Settings("duplicate-rows", "sessions");
        String row = session("same", START);
        JsonNode projected = project("same", null, START, row);
        assertSearch(
                s,
                List.of(
                        get(
                                        "/sessions?first=100",
                                        "{\"items\":["
                                                + row
                                                + "],\"has_next_page\":true,\"end_cursor\":\"n\",\"total\":0}")
                                .put("Link", "<https://devinai-trap.invalid/private>; rel=next"),
                        get(
                                "/sessions?first=100&after=n",
                                "{\"items\":[" + row + "],\"total\":null}")),
                projected,
                projected);
    }

    @Test
    void permitsEmptyProgressAndCapsItsBudget() throws Exception {
        Settings good = new Settings("empty-progress", "knowledge_notes");
        assertSearch(
                good,
                List.of(
                        get("/knowledge/notes?first=100", page("n")),
                        get("/knowledge/notes?first=100&after=n", page(null))));
        Settings cap = new Settings("empty-budget", "session_messages");
        cap.pages = 2;
        fails(
                cap,
                List.of(
                        get("/sessions?first=100", page(null, session("a", START))),
                        get("/sessions/devin-a/messages?first=100", page("next"))),
                "max_pages exhausted");
    }

    @Test
    void rejectsBadContinuationsAndLoopsBeforeExport() throws Exception {
        fails(
                new Settings("no-cursor", "sessions"),
                List.of(get("/sessions?first=100", "{\"items\":[],\"has_next_page\":true}")),
                "continuation is missing or invalid");
        fails(
                new Settings("no-paging-flag", "sessions"),
                List.of(get("/sessions?first=100", "{\"items\":[],\"end_cursor\":\"x\"}")),
                "continuation is missing has_next_page");
        fails(
                new Settings("cycle", "sessions"),
                List.of(
                        get("/sessions?first=100", page("a")),
                        get("/sessions?first=100&after=a", page("b")),
                        get("/sessions?first=100&after=b", page("a", session("unused", START)))),
                "pagination cursor repeated");
    }

    @Test
    void validatesWholePagesBeforeEmittingAnyPrefix() throws Exception {
        fails(
                new Settings("bad-time", "sessions"),
                List.of(
                        get(
                                "/sessions?first=100",
                                page(
                                        null,
                                        session("good", START),
                                        "{\"session_id\":\"invalid\",\"created_at\":1.25}"))),
                "invalid epoch-second created_at");
        fails(
                new Settings("bad-parent", "session_messages"),
                List.of(
                        get(
                                "/sessions?first=100",
                                page(
                                        null,
                                        session("good", START),
                                        session("../unexpected", START)))),
                "invalid session ID");
        Settings size = new Settings("oversized-items", "sessions");
        size.size = 1;
        fails(
                size,
                List.of(
                        get(
                                "/sessions?first=1",
                                page(null, session("a", START), session("b", START)))),
                "items are missing or exceed page_size");
    }

    @Test
    void validatesSourceOptionsWithoutConnecting() throws Exception {
        Settings org = new Settings("bad-organization", "sessions");
        org.org = "invalid/path";
        fails(org, List.of(), "org_id must start with org-");
        Settings token = new Settings("bad-token", "sessions");
        token.token = "legacy-token";
        fails(token, List.of(), "valid v3 cog_ Bearer");
        Settings date = new Settings("date-wrong-resource", "knowledge_notes");
        date.start = "2024-01-01T00:00:00Z";
        fails(date, List.of(), "start_date only applies");
        Settings size = new Settings("invalid-size", "sessions");
        size.size = 201;
        fails(size, List.of(), "page_size is outside");
    }

    @Test
    void propagatesAuthorizationAndExpiredCursorWithoutSensitiveBodies() throws Exception {
        for (int status : List.of(401, 403, 404, 410, 422)) {
            Settings s = new Settings("status-" + status, "sessions");
            s.attempts = 3;
            fails(
                    s,
                    List.of(
                            get("/sessions?first=100", "private-provider-message")
                                    .put("status", status)),
                    "HTTP " + status);
        }
    }

    @Test
    void retriesOnlyTheSameReadAndHonorsRetryAfterWithinDeadline() throws Exception {
        Settings s = new Settings("retry", "sessions");
        s.attempts = 3;
        String row = session("done", START);
        assertSearch(
                s,
                List.of(
                        get("/sessions?first=100", "").put("status", 429).put("Retry-After", "1"),
                        get("/sessions?first=100", "").put("status", 503),
                        get("/sessions?first=100", page(null, row))),
                project("done", null, START, row));
        delayAtLeast(s.name, 900);

        Settings longDelay = new Settings("delay-budget", "sessions");
        longDelay.attempts = 2;
        longDelay.operation = 3000;
        fails(
                longDelay,
                List.of(
                        get("/sessions?first=100", "")
                                .put("status", 429)
                                .put("retry_after_date_seconds", 90)),
                "retry delay exceeds request deadline");
    }

    @Test
    void keepsTlsTrustAndHostVerificationAndNeverFollowsRedirect() throws Exception {
        Settings wrongTrustSettings = new Settings("bad-trust", "sessions");
        wrongTrustSettings.trust = wrongTrust;
        fails(wrongTrustSettings, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("wrong-name");
        Settings wrongHostname = new Settings("bad-hostname", "sessions");
        wrongHostname.trust = wrongNameTrust;
        fails(wrongHostname, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("trusted");
        fails(
                new Settings("redirect", "sessions"),
                List.of(get("/sessions?first=100", "").put("mode", "redirect").put("status", 307)),
                "HTTP 307");
    }

    @Test
    void boundsGzipAndRejectsMalformedJsonAndUtf8() throws Exception {
        String row = message(0);
        Settings gzip = new Settings("gzip", "session_messages");
        assertSearch(
                gzip,
                List.of(
                        get("/sessions?first=100", page(null, session("a", START))),
                        get("/sessions/devin-a/messages?first=100", page(null, row))
                                .put("mode", "gzip")),
                project("event-0", "a", START, row));
        Settings expanded = new Settings("expanded", "sessions");
        expanded.bytes = 1024;
        fails(
                expanded,
                List.of(
                        get("/sessions?first=100", page(null, session("a".repeat(2000), START)))
                                .put("mode", "gzip")),
                "max_response_bytes");
        fails(
                new Settings("utf8", "sessions"),
                List.of(
                        get("/sessions?first=100", "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "not valid UTF-8 JSON");
        fails(
                new Settings("dup-field", "sessions"),
                List.of(get("/sessions?first=100", "{\"items\":[],\"items\":[]}")),
                "invalid JSON response");
    }

    @Test
    void closesStreamingIoOnDeadlineAndRealCancellation() throws Exception {
        Settings deadline = new Settings("deadline", "sessions");
        deadline.request = 2000;
        deadline.operation = 3000;
        fails(
                deadline,
                List.of(get("/sessions?first=100", page(null)).put("mode", "trickle")),
                "request deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));

        Settings cancel = new Settings("cancel", "sessions");
        program(
                cancel.name,
                List.of(get("/sessions?first=100", page(null)).put("mode", "trickle")));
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
    void restoresADirectCursorFromARealZetaSavepoint() throws Exception {
        Settings s = new Settings("direct-save", "sessions");
        String a = session("a", START), b = session("b", START + 1);
        JsonNode first = project("a", null, START, a);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                get("/sessions?first=100", page("n", a)),
                                get("/sessions?first=100&after=n", page(null, b))
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(first));
        program("direct-resume", List.of(get("/sessions?first=100&after=n", page(null, b))));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("direct-resume", 1);
        assertRows(s.name, List.of(first, project("b", null, START + 1, b)));
    }

    @Test
    void restoresTheParentAndChildCursorFromARealZetaSavepoint() throws Exception {
        Settings s = new Settings("parent-save", "session_messages");
        ObjectNode parent =
                get("/sessions?first=100", page(null, session("a", START), session("b", START)));
        JsonNode first = project("event-0", "a", START, message(0));
        String id =
                saveBlocked(
                        s,
                        List.of(
                                parent,
                                get("/sessions/devin-a/messages?first=100", page("n", message(0))),
                                get(
                                                "/sessions/devin-a/messages?first=100&after=n",
                                                page(null, message(1)))
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(first));
        program(
                "parent-resume",
                List.of(
                        parent,
                        get("/sessions/devin-a/messages?first=100&after=n", page(null, message(1))),
                        get("/sessions/devin-b/messages?first=100", page(null, message(2)))));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("parent-resume", 3);
        assertRows(
                s.name,
                List.of(
                        first,
                        project("event-1", "a", START + 1, message(1)),
                        project("event-2", "b", START + 2, message(2))));
    }

    @Test
    void restoresACompletedSourceWithoutAnyHttpOrRepeatedRows() throws Exception {
        Settings s = new Settings("terminal", "sessions");
        String row = session("done", START);
        List<JsonNode> wanted = List.of(project("done", null, START, row));
        program(s.name, List.of(get("/sessions?first=100", page(null, row))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/devinai-terminal.conf", id, s.variables()));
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
                tasks.submit(() -> engine.restoreJob("/devinai-terminal.conf", id, s.variables()));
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
    void verifiesPackagedRawOffsetAndRejectsChangedPagesOrAncestry() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            rows.add(message(i));
        }
        ObjectNode parent = get("/sessions?first=40", page(null, session("a", START)));
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-order",
                        "changed-suffix",
                        "changed-parent")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-order")) {
                Collections.swap(replay, 0, 1);
            } else if (mode.equals("changed-prefix") || mode.equals("changed-suffix")) {
                int index = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(index, replay.get(index).replace("discussion", "changed"));
            }
            String name = "probe-" + mode;
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    parent,
                                    get(
                                            "/sessions/devin-a/messages?first=40",
                                            page(null, rows.toArray(new String[0])))));
            boolean changedParent = mode.equals("changed-parent");
            steps.add(
                    changedParent
                            ? get("/sessions?first=40", page(null, session("b", START)))
                            : parent);
            if (!changedParent) {
                steps.add(
                        get(
                                "/sessions/devin-a/messages?first=40",
                                page(null, replay.toArray(new String[0]))));
            }
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String page(String after, String... rows) {
        ArrayNode items = JSON.createArrayNode();
        for (String row : rows) {
            try {
                items.add(JSON.readTree(row));
            } catch (IOException error) {
                throw new IllegalArgumentException("invalid fixture row", error);
            }
        }
        ObjectNode result = JSON.createObjectNode();
        result.set("items", items);
        return result.put("has_next_page", after != null).put("end_cursor", after).toString();
    }

    private static String session(String id, long created) {
        return "{\"session_id\":\""
                + id
                + "\",\"created_at\":"
                + created
                + ",\"updated_at\":"
                + created
                + ",\"status\":\"finished\",\"tags\":[],\"org_id\":\"org-fixture\","
                + "\"url\":\"https://app.devin.ai/sessions/fixture\","
                + "\"acus_consumed\":123456789012345678.12345678900,\"pull_requests\":[]}";
    }

    private static String message(int sequence) {
        return "{\"event_id\":\"event-"
                + sequence
                + "\",\"created_at\":"
                + (START + sequence)
                + ",\"source\":\"devin\",\"message\":\"discussion Ω\",\"username\":null}";
    }

    private static ObjectNode get(String target, String response) {
        return JSON.createObjectNode().put("target", ROOT + target).put("response", response);
    }

    private static ObjectNode project(String id, String parent, long timestamp, String raw)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("entity_id", id)
                        .put("parent_id", parent)
                        .put("created_at", timestamp);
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
            assertTrue(parsed.isObject() && parsed.size() == 4, line);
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
        assertFalse(output.contains(DevinAIPeer.SECRET), "token leaked");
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
                                DevinAIPeer.PASSWORD,
                                "-keypass",
                                DevinAIPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DevinAIPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/devinai-peer/" + name + ".pem";
    }

    /**
     * Configures one organization resource and a synthetic service credential.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name, resource;
        String token = DevinAIPeer.SECRET, trust = DevinAIIT.trust, org = "org-fixture";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int pages = 10000, size = 100;
        String start;

        Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        String file() {
            return start == null ? "/devinai.conf" : "/devinai-start.conf";
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.resource=" + resource,
                "api.token=" + token,
                "api.org=" + org,
                "api.certificate=" + trust,
                "api.read_timeout=" + request,
                "api.deadline=" + operation,
                "api.attempts=" + attempts,
                "api.bytes=" + bytes,
                "api.pages=" + pages,
                "api.size=" + size,
                "api.start=" + start
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/devinai-peer";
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
            container.withExtraHost(DevinAIPeer.HOST, "127.0.0.1");
            container.withExtraHost("devinai-trap.invalid", "127.0.0.1");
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
                stage(container, DevinAIPeer.class);
                stage(container, DevinAIRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java DevinAI fixture", failure);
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
                    DevinAIPeer.class.getName(),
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
                    DevinAIRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/devinai-" + name;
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
