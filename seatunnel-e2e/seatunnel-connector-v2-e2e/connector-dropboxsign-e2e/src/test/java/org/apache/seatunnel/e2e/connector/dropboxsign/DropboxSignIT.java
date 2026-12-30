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
package org.apache.seatunnel.e2e.connector.dropboxsign;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignRecoveryProbe;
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
 * Verifies Dropbox Sign lists and exact time bounds through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures validate each native request, response envelope, time window and session
 * parent alongside a transactional sink.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DropboxSignIT extends TestSuiteBase {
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
        trust = identity("trusted", DropboxSignPeer.HOST);
        wrongTrust = identity("untrusted", DropboxSignPeer.HOST);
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

    private static final String SIGNATURES = "signature_requests";
    private static final String TEMPLATES = "templates";
    private static final long FIRST = 1704110400L;
    private static final long END = 1704153600L;
    private static final String CREATED = "created%3A%5B2024-01-01+TO+2024-01-02%5D";

    @Test
    void readsSignatureRequestsWithExactInclusiveEpochBoundariesAndBasic() throws Exception {
        String exact =
                "{\"signature_request_id\":\"request-a\",\"created_at\":"
                        + FIRST
                        + ",\"title\":\"合约 Ω\",\"requester_email_address\":\"reader@example.invalid\","
                        + "\"signing_url\":\"https://sign.example.invalid/credential-required\","
                        + "\"signatures\":[{\"signature_id\":\"signer-a\",\"status_code\":\"awaiting_signature\","
                        + "\"signed_at\":null}],\"metadata\":{\"int\":9007199254740993,"
                        + "\"amount\":123456789012345678.12345678900}}";
        String end = signature("request-b", END);
        ObjectNode payload =
                (ObjectNode)
                        JSON.readTree(
                                page(
                                        SIGNATURES,
                                        1,
                                        20,
                                        1,
                                        4,
                                        signature("too-old", FIRST - 1),
                                        exact,
                                        end,
                                        signature("too-new", END + 1)));
        payload.putArray("warnings").addObject().put("warning_msg", "provider warning");
        assertSearch(
                new Settings("signatures", SIGNATURES),
                List.of(get(signaturePath(1, 20), payload.toString())),
                project("request-a", FIRST, exact),
                project("request-b", END, end));
    }

    @Test
    void readsOlderTemplatesUpdatedInRangeWithoutSendingACreationQuery() throws Exception {
        String oldCreatedNewUpdate =
                "{\"template_id\":\"T-keep\",\"updated_at\":"
                        + (FIRST + 1)
                        + ",\"title\":\"template\",\"is_creator\":false,\"is_locked\":null,"
                        + "\"metadata\":{\"old_created_marker\":\"2019-01-01\"},"
                        + "\"documents\":[{\"name\":\"two pages\",\"form_fields\":[]}]}";
        assertSearch(
                new Settings("updated-templates", TEMPLATES),
                List.of(
                        get(
                                templatePath(1, 20),
                                page(TEMPLATES, 1, 20, 2, 2, template("T-old", FIRST - 1, "old"))),
                        get(
                                templatePath(2, 20),
                                page(
                                        TEMPLATES,
                                        2,
                                        20,
                                        2,
                                        2,
                                        oldCreatedNewUpdate,
                                        template("T-future", END + 1, "future")))),
                project("T-keep", FIRST + 1, oldCreatedNewUpdate));
    }

    @Test
    void preservesFractionalOffsetBoundsAndBuildsUtcDaySearch() throws Exception {
        Settings s = new Settings("utc-bounds", SIGNATURES);
        s.start = "2024-01-01T07:00:00.001-05:00";
        s.end = "2024-01-02T08:00:00.999+08:00";
        String accepted = signature("eligible", FIRST + 1), end = signature("end", END);
        assertSearch(
                s,
                List.of(
                        get(
                                signaturePath(1, 20),
                                page(
                                        SIGNATURES,
                                        1,
                                        20,
                                        1,
                                        4,
                                        signature("left", FIRST),
                                        accepted,
                                        end,
                                        signature("right", END + 1)))),
                project("eligible", FIRST + 1, accepted),
                project("end", END, end));
    }

    @Test
    void continuesShortAndEmptyPagesAndIgnoresMovingTotals() throws Exception {
        String a = template("T-a", FIRST, "first"), b = template("T-b", FIRST + 1, "last");
        assertSearch(
                new Settings("pages", TEMPLATES),
                List.of(
                        get(templatePath(1, 20), page(TEMPLATES, 1, 20, 3, 900, a)),
                        get(templatePath(2, 20), page(TEMPLATES, 2, 20, 3, 0)),
                        get(templatePath(3, 20), page(TEMPLATES, 3, 20, 3, 1, b))),
                project("T-a", FIRST, a),
                project("T-b", FIRST + 1, b));
        assertSearch(
                new Settings("empty", TEMPLATES),
                List.of(get(templatePath(1, 20), page(TEMPLATES, 1, 20, 0, 0))));
    }

    @Test
    void enforcesThePageBudgetOnAdvertisedContinuation() throws Exception {
        Settings s = new Settings("limited", TEMPLATES);
        s.pages = 1;
        fails(
                s,
                List.of(get(templatePath(1, 20), page(TEMPLATES, 1, 20, 2, 0))),
                "max_pages exhausted");
    }

    @Test
    void rejectsPaginationMismatchesAndMalformedRowsBeforeOutput() throws Exception {
        fails(
                new Settings("wrong-page", SIGNATURES),
                List.of(
                        get(
                                signaturePath(1, 20),
                                page(SIGNATURES, 2, 20, 2, 1, signature("unused", FIRST)))),
                "list_info does not match");
        fails(
                new Settings("missing-pager", TEMPLATES),
                List.of(get(templatePath(1, 20), "{\"templates\":[]}")),
                "invalid page coordinate");
        fails(
                new Settings("negative-totals", TEMPLATES),
                List.of(get(templatePath(1, 20), page(TEMPLATES, 1, 20, 1, -1))),
                "invalid num_results");
        fails(
                new Settings("bad-id", TEMPLATES),
                List.of(
                        get(
                                templatePath(1, 20),
                                page(
                                        TEMPLATES,
                                        1,
                                        20,
                                        1,
                                        2,
                                        template("good", FIRST, "keep only after validation"),
                                        "{\"template_id\":null,\"updated_at\":1704110400}"))),
                "invalid resource identity");
        fails(
                new Settings("bad-time", TEMPLATES),
                List.of(
                        get(
                                templatePath(1, 20),
                                page(
                                        TEMPLATES,
                                        1,
                                        20,
                                        1,
                                        1,
                                        "{\"template_id\":\"bad\",\"updated_at\":1.75}"))),
                "invalid Unix-second cursor time");
    }

    @Test
    void declinesInvalidInputsAndFutureWindowWithoutHttps() throws Exception {
        Settings wrong = new Settings("colon", SIGNATURES);
        wrong.token = "api:key";
        fails(wrong, List.of(), "API key without a colon");
        Settings date = new Settings("invalid-start", TEMPLATES);
        date.start = "01/01/2024";
        fails(date, List.of(), "start_date must be an ISO-8601");
        Settings backwards = new Settings("backwards", TEMPLATES);
        backwards.end = "2023-01-01T00:00:00Z";
        fails(backwards, List.of(), "end_date precedes");
        Settings size = new Settings("size", TEMPLATES);
        size.size = 101;
        fails(size, List.of(), "page_size is outside");
        Settings future = new Settings("future", TEMPLATES);
        future.start = "2099-01-01T00:00:00Z";
        future.config = "/dropboxsign-no-end.conf";
        assertSearch(future, List.of());
    }

    @Test
    void appliesRelativeAndAbsoluteRateAdviceWithinTheGetBudget() throws Exception {
        Settings s = new Settings("retry", TEMPLATES);
        s.attempts = 3;
        String path = templatePath(1, 20);
        assertSearch(
                s,
                List.of(
                        get(path, "").put("status", 429).put("Retry-After", "1"),
                        get(path, "").put("status", 429).put("reset_after_seconds", 3),
                        get(path, page(TEMPLATES, 1, 20, 0, 0))));
        List<String> times = engine.lines(s.name + ".times");
        assertTrue(Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= 900);
        assertTrue(Long.parseLong(times.get(2)) - Long.parseLong(times.get(1)) >= 1700);

        Settings over = new Settings("over-budget", TEMPLATES);
        over.attempts = 2;
        over.operation = 2000;
        fails(
                over,
                List.of(get(path, "").put("status", 429).put("reset_after_seconds", 90)),
                "retry delay exceeds request deadline");
    }

    @Test
    void waitsForTheAdvertisedQuotaResetOnTheNextPage() throws Exception {
        Settings s = new Settings("quota", TEMPLATES);
        assertSearch(
                s,
                List.of(
                        get(templatePath(1, 20), page(TEMPLATES, 1, 20, 2, 0))
                                .put("X-RateLimit-Remaining", "0")
                                .put("reset_after_seconds", 3),
                        get(templatePath(2, 20), page(TEMPLATES, 2, 20, 2, 0))));
        delayAtLeast(s.name, 1700L);
    }

    @Test
    void reportsPermanentErrorsWithoutLeakingCredentialsOrRemoteBodies() throws Exception {
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("status-" + status, SIGNATURES);
            s.attempts = 3;
            fails(
                    s,
                    List.of(
                            get(signaturePath(1, 20), "private-provider-message")
                                    .put("status", status)),
                    "HTTP " + status);
        }
    }

    @Test
    void verifiesTlsTrustAndNameAndRejectsRedirectLocations() throws Exception {
        Settings s = new Settings("wrong-anchor", TEMPLATES);
        s.trust = wrongTrust;
        fails(s, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name", TEMPLATES);
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("trusted");
        fails(
                new Settings("redirect", TEMPLATES),
                List.of(get(templatePath(1, 20), "").put("mode", "redirect").put("status", 307)),
                "HTTP 307");
    }

    @Test
    void boundsCompressedResponsesAndRejectsMalformedJsonAndUtf8() throws Exception {
        String a = template("gzip-id", FIRST, "gzip");
        String path = templatePath(1, 20);
        assertSearch(
                new Settings("gzip", TEMPLATES),
                List.of(get(path, page(TEMPLATES, 1, 20, 1, 1, a)).put("mode", "gzip")),
                project("gzip-id", FIRST, a));
        Settings oversized = new Settings("oversized", TEMPLATES);
        oversized.bytes = 1024;
        fails(
                oversized,
                List.of(
                        get(
                                        path,
                                        page(
                                                TEMPLATES,
                                                1,
                                                20,
                                                1,
                                                1,
                                                template("huge", FIRST, "a".repeat(2000))))
                                .put("mode", "gzip")),
                "max_response_bytes");
        fails(
                new Settings("duplicate-json", TEMPLATES),
                List.of(get(path, "{\"templates\":[],\"templates\":[]}")),
                "invalid JSON response");
        fails(
                new Settings("utf8", TEMPLATES),
                List.of(
                        get(path, "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "not valid UTF-8 JSON");
    }

    @Test
    void stopsContinuousReadsOnTheDeadlineOrRealCancellation() throws Exception {
        String path = templatePath(1, 20);
        String body = page(TEMPLATES, 1, 20, 1, 0);
        Settings deadline = new Settings("deadline", TEMPLATES);
        deadline.request = 2000;
        deadline.operation = 3000;
        fails(
                deadline,
                List.of(get(path, body).put("mode", "trickle")),
                "request deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));

        Settings cancel = new Settings("cancel", TEMPLATES);
        program(cancel.name, List.of(get(path, body).put("mode", "trickle")));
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
    void restoresTheSuccessfulQueryAndPendingPageFromARealZetaSavepoint() throws Exception {
        Settings s = new Settings("resume-page", SIGNATURES);
        String a = signature("A", FIRST), b = signature("B", END);
        JsonNode first = project("A", FIRST, a);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                get(signaturePath(1, 20), page(SIGNATURES, 1, 20, 2, 2, a)),
                                get(signaturePath(2, 20), page(SIGNATURES, 2, 20, 2, 2, b))
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(first));
        program(
                "resume-tail",
                List.of(get(signaturePath(2, 20), page(SIGNATURES, 2, 20, 2, 2, b))));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("resume-tail", 1);
        assertRows(s.name, List.of(first, project("B", END, b)));
    }

    @Test
    void restoresTerminalSourceWithoutAnotherApiCall() throws Exception {
        Settings s = new Settings("terminal", TEMPLATES);
        String a = template("T", FIRST, "terminal");
        List<JsonNode> wanted = List.of(project("T", FIRST, a));
        program(s.name, List.of(get(templatePath(1, 20), page(TEMPLATES, 1, 20, 1, 1, a))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/dropboxsign-terminal.conf", id, s.variables()));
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
                tasks.submit(
                        () -> engine.restoreJob("/dropboxsign-terminal.conf", id, s.variables()));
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
    void verifiesRawReplayWithAnExcludedPrefixAndRejectsChanges() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            rows.add(template("T-" + i, FIRST + i - 1, "probe Ω"));
        }
        for (String mode :
                List.of(
                        "resume",
                        "changed-filtered",
                        "changed-order",
                        "changed-suffix",
                        "changed-next")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-order")) {
                Collections.swap(replay, 1, 2);
            } else if (mode.equals("changed-filtered") || mode.equals("changed-suffix")) {
                int index = mode.equals("changed-filtered") ? 0 : 32;
                replay.set(index, replay.get(index).replace("probe", "changed"));
            }
            String name = "probe-" + mode;
            program(
                    name,
                    List.of(
                            get(
                                    templatePath(1, 40),
                                    page(TEMPLATES, 1, 40, 1, 33, rows.toArray(new String[0]))),
                            get(
                                    templatePath(1, 40),
                                    page(
                                            TEMPLATES,
                                            1,
                                            40,
                                            mode.equals("changed-next") ? 2 : 1,
                                            500,
                                            replay.toArray(new String[0])))));
            success(engine.probe(mode));
            consumed(name, 2);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String signaturePath(int page, int size) {
        return "/v3/signature_request/list?page="
                + page
                + "&page_size="
                + size
                + "&query="
                + CREATED;
    }

    private static String templatePath(int page, int size) {
        return "/v3/template/list?page=" + page + "&page_size=" + size;
    }

    private static String signature(String id, long time) {
        return "{\"signature_request_id\":\""
                + id
                + "\",\"created_at\":"
                + time
                + ",\"test_mode\":false}";
    }

    private static String template(String id, long time, String title) {
        return "{\"template_id\":\""
                + id
                + "\",\"updated_at\":"
                + time
                + ",\"title\":\""
                + title
                + "\",\"metadata\":{\"keep\":null}}";
    }

    private static ObjectNode get(String target, String response) {
        return JSON.createObjectNode().put("target", target).put("response", response);
    }

    private static String page(
            String field, int number, int size, int pages, int total, String... rows) {
        return "{\""
                + field
                + "\":["
                + String.join(",", rows)
                + "],\"list_info\":{\"page\":"
                + number
                + ",\"page_size\":"
                + size
                + ",\"num_pages\":"
                + pages
                + ",\"num_results\":"
                + total
                + "}}";
    }

    private static ObjectNode project(String id, long timestamp, String raw) throws IOException {
        ObjectNode row = JSON.createObjectNode().put("entity_id", id);
        row.set("cursor_time", JSON.readTree(Long.toString(timestamp)));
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
        assertFalse(output.contains(DropboxSignPeer.SECRET), "token leaked");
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
                                DropboxSignPeer.PASSWORD,
                                "-keypass",
                                DropboxSignPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DropboxSignPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/dropboxsign-peer/" + name + ".pem";
    }

    /**
     * Configures one list and its finite read options.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name, resource;
        String token = DropboxSignPeer.SECRET, trust = DropboxSignIT.trust;
        String start = "2024-01-01T12:00:00Z", end = "2024-01-02T00:00:00Z";
        String config = "/dropboxsign.conf";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int pages = 10000, size = 20;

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
                "api.pages=" + pages,
                "api.size=" + size
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/dropboxsign-peer";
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
            container.withExtraHost(DropboxSignPeer.HOST, "127.0.0.1");
            container.withExtraHost("dropboxsign-trap.invalid", "127.0.0.1");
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
                stage(container, DropboxSignPeer.class);
                stage(container, DropboxSignRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java DropboxSign fixture", failure);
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
                    DropboxSignPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/dropboxsign.conf",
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
                    DropboxSignRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/dropboxsign-" + name;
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
