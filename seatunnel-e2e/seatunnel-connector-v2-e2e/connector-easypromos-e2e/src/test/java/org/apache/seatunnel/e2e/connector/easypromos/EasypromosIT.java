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
package org.apache.seatunnel.e2e.connector.easypromos;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosRecoveryProbe;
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
 * Verifies native Easypromos account collections and rankings through the real Java 11 Zeta engine
 * and HTTPS.
 *
 * <p>An independent TLS peer checks parent scopes, cursor requests and account credentials. A
 * transactional sink verifies exact output and job recovery.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EasypromosIT extends TestSuiteBase {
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
        trust = identity("trusted", EasypromosPeer.HOST);
        wrongTrust = identity("untrusted", EasypromosPeer.HOST);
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

    private static final String PROMOTIONS = "/v2/promotions";
    private static final String USERS = "users";
    private static final String RECEIPT_DATE = "2024-02-29T00:00:00+00:00";

    @Test
    void readsAllSevenNativeResourcesThroughZeta() throws Exception {
        String promo = promotion(101, "Campaign Ω");
        String brand = "{\"id\":31,\"name\":\"Brand Ω\"}";
        String user = "{\"id\":201,\"promotion_id\":101,\"email\":null,\"segments\":[\"VIP\"]}";
        String stage = "{\"id\":301,\"name\":\"Stage Ω\",\"type\":7,\"visible\":false}";
        String participation =
                "{\"id\":401,\"promotion_id\":101,\"stage_id\":301,\"user_id\":201,"
                        + "\"created\":\""
                        + RECEIPT_DATE
                        + "\",\"points\":4,\"status\":1,\"internal_comment\":null,"
                        + "\"completed\":true,\"data\":[{\"ref\":\"weight\",\"title\":\"Weight\",\"values\":[\"12345678901234567890123456789.0100\"]}]}";
        String prize =
                "{\"id\":501,\"user_id\":201,\"prize_type\":{\"id\":2,\"name\":\"A\",\"qty\":3,"
                        + "\"assignation_type\":4},\"created\":\""
                        + RECEIPT_DATE
                        + "\",\"code\":null}";
        String ranking = "{\"id\":201,\"promotion_id\":101,\"points\":69.25,\"email\":null}";
        String[][] contracts = {
            {"promotions", PROMOTIONS, promo, "101", null},
            {"organizing_brands", "/v2/organizing_brands", brand, "31", null},
            {"stages", "/v2/stages/101", stage, "301", "101"},
            {USERS, "/v2/users/101", user, "201", "101"},
            {"participations", "/v2/participations/101", participation, "401", "101"},
            {"prizes", "/v2/prizes/101", prize, "501", "101"},
            {"rankings", "/v2/ranking/101", ranking, "201", "101"}
        };
        for (String[] row : contracts) {
            Settings s = new Settings("catalog-" + row[0], row[0]);
            List<ObjectNode> steps = new ArrayList<>();
            if (row[4] != null) {
                steps.add(get(PROMOTIONS, page(0, promo)));
            }
            steps.add(get(row[1], row[0].equals("rankings") ? array(row[2]) : page(0, row[2])));
            assertSearch(s, steps, project(row[3], row[4], row[2]));
        }
    }

    @Test
    void scopesEveryChildToItsPromotionAcrossBothCursorLevels() throws Exception {
        Settings s = new Settings("two-level", USERS);
        String a = user(7, 101), b = user(7, 202), c = user(7, 303);
        assertSearch(
                s,
                List.of(
                        get(PROMOTIONS, page(900, promotion(101, "A"), promotion(202, "B"))),
                        get("/v2/users/101", page(97, a)),
                        get("/v2/users/101?next_cursor=97", page(5)),
                        get("/v2/users/101?next_cursor=5", page(0, a)),
                        get("/v2/users/202", page(0, b)),
                        get(PROMOTIONS + "?next_cursor=900", page(0, promotion(303, "C"))),
                        get("/v2/users/303", page(0, c))),
                project("7", "101", a),
                project("7", "101", a),
                project("7", "202", b),
                project("7", "303", c));
    }

    @Test
    void readsStageContinuationOnlyWhenTheProviderSuppliesIt() throws Exception {
        String stage = "{\"id\":17,\"name\":\"s\"}";
        assertSearch(
                new Settings("stage-cursor", "stages"),
                List.of(
                        get(PROMOTIONS, page(0, promotion(9, "P"))),
                        get("/v2/stages/9", page(82)),
                        get(
                                "/v2/stages/9?next_cursor=82",
                                "{\"items\":"
                                        + array(stage)
                                        + ",\"paging\":{\"next_cursor\":0,\"items_page\":1}}")),
                project("17", "9", stage));
    }

    @Test
    void skipsEmptyParentPagesAndNeverInventsAChildRequest() throws Exception {
        assertSearch(
                new Settings("empty-parent", USERS),
                List.of(
                        get(PROMOTIONS, page(500)),
                        get(
                                PROMOTIONS + "?next_cursor=500",
                                "{\"items\":[],\"paging\":{\"items_page\":0}}")));
    }

    @Test
    void handlesNativeMaximumPageAndRankingSizesWithoutInventingContinuations() throws Exception {
        List<String> rows = new ArrayList<>(), ranked = new ArrayList<>();
        List<JsonNode> expected = new ArrayList<>(), rankingOutput = new ArrayList<>();
        for (int i = 1; i <= 100; i++) {
            String brand = "{\"id\":" + i + ",\"name\":\"Brand-" + i + "\"}";
            rows.add(brand);
            expected.add(project(Integer.toString(i), null, brand));
            if (i <= 25) {
                String winner = "{\"id\":" + i + ",\"promotion_id\":31,\"points\":12.25}";
                ranked.add(winner);
                rankingOutput.add(project(Integer.toString(i), "31", winner));
            }
        }
        assertSearch(
                new Settings("full-page", "organizing_brands"),
                List.of(
                        get("/v2/organizing_brands", page(2147483647, rows.toArray(new String[0]))),
                        get("/v2/organizing_brands?next_cursor=2147483647", page(0))),
                expected.toArray(new JsonNode[0]));
        assertSearch(
                new Settings("top-ranking", "rankings"),
                List.of(
                        get(PROMOTIONS, page(0, promotion(31, "One"), promotion(32, "None"))),
                        get("/v2/ranking/31", array(ranked.toArray(new String[0]))),
                        get("/v2/ranking/32", "[]")),
                rankingOutput.toArray(new JsonNode[0]));
    }

    @Test
    void acceptsLegacyDecimalIdentityButPreservesItsRawJsonType() throws Exception {
        String a = "{\"id\":\"2147483647\",\"name\":\"legacy\",\"metadata\":{\"null\":null}}";
        assertSearch(
                new Settings("legacy-id", "organizing_brands"),
                List.of(get("/v2/organizing_brands", page(0, a))),
                project("2147483647", null, a));
    }

    @Test
    void rejectsMismatchedParentAndMalformedIdentityBeforeAnyPageRows() throws Exception {
        fails(
                new Settings("scope-mismatch", USERS),
                List.of(
                        get(PROMOTIONS, page(0, promotion(101, "P"))),
                        get("/v2/users/101", page(0, user(1, 101), user(2, 202)))),
                "promotion_id conflicts");
        for (String identity :
                List.of("0", "-1", "2147483648", "1.5", "\"../../x\"", "\"01\"", "null")) {
            String name = "id-" + Math.abs(identity.hashCode());
            fails(
                    new Settings(name, "promotions"),
                    List.of(get(PROMOTIONS, page(0, "{\"id\":" + identity + "}"))),
                    "invalid id");
        }
        fails(
                new Settings("primitive-row", "promotions"),
                List.of(get(PROMOTIONS, page(0, "1"))),
                "non-object row");
    }

    @Test
    void rejectsInvalidPagingEnvelopesAndRankingShape() throws Exception {
        fails(
                new Settings("no-paging", "promotions"),
                List.of(get(PROMOTIONS, "{\"items\":[]}")),
                "no paging object");
        fails(
                new Settings("bad-count", "promotions"),
                List.of(get(PROMOTIONS, "{\"items\":[],\"paging\":{\"items_page\":1}}")),
                "items_page does not match");
        fails(
                new Settings("noninteger-cursor", "promotions"),
                List.of(get(PROMOTIONS, "{\"items\":[],\"paging\":{\"next_cursor\":\"4\"}}")),
                "invalid next_cursor");
        fails(
                new Settings("negative-cursor", "promotions"),
                List.of(get(PROMOTIONS, "{\"items\":[],\"paging\":{\"next_cursor\":-1}}")),
                "invalid next_cursor");
        fails(
                new Settings("enveloped-ranking", "rankings"),
                List.of(
                        get(PROMOTIONS, page(0, promotion(9, "P"))),
                        get("/v2/ranking/9", page(0, user(2, 9)))),
                "bounded native row array");
    }

    @Test
    void rejectsCursorLoopsAndEnforcesOneGlobalLogicalPageBudget() throws Exception {
        fails(
                new Settings("cursor-loop", "promotions"),
                List.of(
                        get(PROMOTIONS, page(8)),
                        get(PROMOTIONS + "?next_cursor=8", page(3)),
                        get(PROMOTIONS + "?next_cursor=3", page(8))),
                "repeats a pagination cursor");
        fails(
                new Settings("child-loop", USERS),
                List.of(
                        get(PROMOTIONS, page(0, promotion(101, "P"))),
                        get("/v2/users/101", page(42)),
                        get("/v2/users/101?next_cursor=42", page(42))),
                "repeats a pagination cursor");
        Settings bounded = new Settings("budget", USERS);
        bounded.pages = 2;
        fails(
                bounded,
                List.of(
                        get(PROMOTIONS, page(0, promotion(101, "A"), promotion(202, "B"))),
                        get("/v2/users/101", page(0))),
                "max_pages exhausted");
    }

    @Test
    void propagatesDisappearingPromotionAndPermanentErrorsWithoutLeakingPayload() throws Exception {
        Settings missing = new Settings("missing-child", USERS);
        missing.attempts = 3;
        fails(
                missing,
                List.of(
                        get(PROMOTIONS, page(0, promotion(101, "P"))),
                        get("/v2/users/101", "private-provider-message").put("status", 404)),
                "HTTP 404");
        for (int status : List.of(400, 401, 403)) {
            Settings s = new Settings("status-" + status, "promotions");
            s.attempts = 3;
            fails(
                    s,
                    List.of(get(PROMOTIONS, "private-provider-message").put("status", status)),
                    "HTTP " + status);
        }
    }

    @Test
    void appliesRetryAdviceAndRateFallbackWithinTheDeadline() throws Exception {
        Settings s = new Settings("retry-after", "promotions");
        s.attempts = 4;
        assertSearch(
                s,
                List.of(
                        get(PROMOTIONS, "").put("status", 503),
                        get(PROMOTIONS, "").put("status", 429).put("Retry-After", "1"),
                        get(PROMOTIONS, "").put("status", 429).put("retry_after_date_seconds", 3),
                        get(PROMOTIONS, page(0))));
        List<String> times = engine.lines(s.name + ".times");
        assertTrue(Long.parseLong(times.get(2)) - Long.parseLong(times.get(1)) >= 900);
        assertTrue(Long.parseLong(times.get(3)) - Long.parseLong(times.get(2)) >= 1700);
        Settings noHeader = new Settings("no-advice-budget", "promotions");
        noHeader.attempts = 2;
        noHeader.operation = 2000;
        fails(
                noHeader,
                List.of(get(PROMOTIONS, "").put("status", 429)),
                "retry delay exceeds request deadline");
    }

    @Test
    void verifiesUntrustedAndWrongHostCertificatesAndRejectsRedirects() throws Exception {
        Settings untrusted = new Settings("untrusted", "promotions");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-host", "promotions");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("trusted");
        fails(
                new Settings("redirect", "promotions"),
                List.of(get(PROMOTIONS, "").put("mode", "redirect").put("status", 307)),
                "HTTP 307");
    }

    @Test
    void enforcesIndependentWireAndExpandedLimitsAndExactUtf8() throws Exception {
        String exact = promotion(8, "Unicode Ω");
        assertSearch(
                new Settings("gzip-exact", "promotions"),
                List.of(get(PROMOTIONS, page(0, exact)).put("mode", "gzip")),
                project("8", null, exact));
        for (String mode : List.of("plain", "gzip")) {
            Settings oversized = new Settings("oversized-" + mode, "promotions");
            oversized.bytes = 1024;
            fails(
                    oversized,
                    List.of(
                            get(PROMOTIONS, page(0, promotion(8, "a".repeat(2400))))
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        int padding = 1024 - page(0, promotion(8, "")).getBytes(StandardCharsets.UTF_8).length;
        for (String mode : List.of("plain", "gzip")) {
            Settings bound = new Settings("exact-cap-" + mode, "promotions");
            bound.bytes = 1024;
            String row = promotion(8, "x".repeat(padding));
            assertSearch(
                    bound,
                    List.of(get(PROMOTIONS, page(0, row)).put("mode", mode)),
                    project("8", null, row));
            Settings over = new Settings("one-over-cap-" + mode, "promotions");
            over.bytes = 1024;
            fails(
                    over,
                    List.of(
                            get(PROMOTIONS, page(0, promotion(8, "x".repeat(padding + 1))))
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1")) {
            fails(
                    new Settings("media-" + mime.length(), "promotions"),
                    List.of(get(PROMOTIONS, page(0, exact)).put("mime", mime)),
                    "media type or charset");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip", "truncated_body")) {
            Settings broken = new Settings("broken-success-" + mode, "promotions");
            broken.attempts = 3;
            fails(
                    broken,
                    List.of(get(PROMOTIONS, page(0, exact)).put("mode", mode)),
                    mode.equals("bad_gzip")
                            ? "malformed gzip"
                            : "incomplete successful response body");
        }
        fails(
                new Settings("bad-utf8", "promotions"),
                List.of(
                        get(PROMOTIONS, "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "not valid UTF-8 JSON");
        fails(
                new Settings("duplicate-key", "promotions"),
                List.of(get(PROMOTIONS, "{\"items\":[],\"items\":[],\"paging\":{}}")),
                "invalid JSON response");
    }

    @Test
    void validatesConfigurationWithoutSendingCredentials() throws Exception {
        Settings anonymous = new Settings("blank-token", "promotions");
        anonymous.token = "";
        fails(anonymous, List.of(), "token must be");
        Settings tooMany = new Settings("max-pages-range", "promotions");
        tooMany.pages = 100001;
        fails(tooMany, List.of(), "max_pages is outside");
        fails(
                new Settings("unknown-resource", "actors"),
                List.of(),
                "resource is not a supported collection");
    }

    @Test
    void interruptsStalledSocketAtTheDeadlineAndOnRealJobCancellation() throws Exception {
        Settings deadline = new Settings("deadline", "promotions");
        deadline.request = 2000;
        deadline.operation = 3000;
        fails(
                deadline,
                List.of(get(PROMOTIONS, page(0)).put("mode", "trickle")),
                "request deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));
        Settings cancel = new Settings("cancel-child", USERS);
        program(
                cancel.name,
                List.of(
                        get(PROMOTIONS, page(0, promotion(9, "P"))),
                        get("/v2/users/9", page(0)).put("mode", "trickle")));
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
            consumed(cancel.name, 2);
            assertRows(cancel.name, List.of());
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresPendingChildPageAndSkipsCommittedPrefixFromRealZetaSavepoint() throws Exception {
        Settings s = new Settings("resume-child", USERS);
        String p = promotion(101, "initial title"), a = user(1, 101), b = user(2, 101);
        JsonNode first = project("1", "101", a);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                get(PROMOTIONS, page(0, p)),
                                get("/v2/users/101", page(91, a)),
                                get("/v2/users/101?next_cursor=91", page(0, b))
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(first));
        program(
                "resume-child-tail",
                List.of(
                        get(PROMOTIONS, page(0, promotion(101, "title changed harmlessly"))),
                        get("/v2/users/101?next_cursor=91", page(0, b))));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("resume-child-tail", 2);
        assertRows(s.name, List.of(first, project("2", "101", b)));
    }

    @Test
    void restoresTerminalPromotionScanWithZeroApiRequests() throws Exception {
        Settings s = new Settings("terminal", "promotions");
        String a = promotion(101, "done");
        List<JsonNode> wanted = List.of(project("101", null, a));
        program(s.name, List.of(get(PROMOTIONS, page(0, a))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/easypromos-terminal.conf", id, s.variables()));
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
                        () -> engine.restoreJob("/easypromos-terminal.conf", id, s.variables()));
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
    void verifiesExactPartialChildReplayAndRejectsParentAndResultChanges() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            rows.add(user(1000 + i, 202));
        }
        String p = promotion(101, "A"), q = promotion(202, "B");
        for (String mode :
                List.of(
                        "resume",
                        "changed-parent",
                        "changed-parent-cursor",
                        "changed-order",
                        "changed-result",
                        "changed-result-cursor")) {
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    get(PROMOTIONS, page(919, p, q)),
                                    get("/v2/users/101", page(0)),
                                    get("/v2/users/202", page(0, rows.toArray(new String[0])))));
            if (mode.equals("changed-parent")) {
                steps.add(get(PROMOTIONS, page(919, q, p)));
            } else if (mode.equals("changed-parent-cursor")) {
                steps.add(get(PROMOTIONS, page(222, p, q)));
            } else {
                steps.add(get(PROMOTIONS, page(919, p, q)));
                List<String> replay = new ArrayList<>(rows);
                if (mode.equals("changed-order")) {
                    Collections.swap(replay, 0, 1);
                } else if (mode.equals("changed-result")) {
                    replay.set(32, replay.get(32).replace("checkpoint payload", "changed"));
                }
                steps.add(
                        get(
                                "/v2/users/202",
                                page(
                                        mode.equals("changed-result-cursor") ? 72 : 0,
                                        replay.toArray(new String[0]))));
                if (mode.equals("resume")) {
                    steps.add(get(PROMOTIONS + "?next_cursor=919", page(0)));
                }
            }
            String name = "probe-" + mode;
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String page(int next, String... rows) {
        return "{\"items\":"
                + array(rows)
                + ",\"paging\":{\"next_cursor\":"
                + (next == 0 ? "null" : Integer.toString(next))
                + ",\"items_page\":"
                + rows.length
                + "}}";
    }

    private static String promotion(int id, String title) {
        return "{\"id\":"
                + id
                + ",\"title\":\""
                + title
                + "\",\"status\":\"draft\","
                + "\"organizing_brand\":{\"id\":31,\"name\":\"Brand\"},\"promotion_type\":0,"
                + "\"timezone\":\"UTC\",\"created\":\""
                + RECEIPT_DATE
                + "\",\"start_date\":\""
                + RECEIPT_DATE
                + "\",\"end_date\":\"2024-03-10T00:00:00Z\",\"default_language\":\"eng\","
                + "\"url\":\"https://example.invalid/promotion\"}";
    }

    private static String user(int id, int promotion) {
        return "{\"id\":"
                + id
                + ",\"promotion_id\":"
                + promotion
                + ",\"email\":null,\"meta_data\":{\"label\":\"checkpoint payload Ω\"}}";
    }

    private static ObjectNode get(String target, String response) {
        return JSON.createObjectNode().put("target", target).put("response", response);
    }

    private static String array(String... rows) {
        return "[" + String.join(",", rows) + "]";
    }

    private static ObjectNode project(String id, String promotion, String raw) throws IOException {
        ObjectNode row =
                JSON.createObjectNode().put("entity_id", id).put("promotion_id", promotion);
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
        assertFalse(output.contains(EasypromosPeer.SECRET), "token leaked");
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
                                EasypromosPeer.PASSWORD,
                                "-keypass",
                                EasypromosPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EasypromosPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/easypromos-peer/" + name + ".pem";
    }

    /**
     * Configures one collection and its finite read options.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name, resource;
        String token = EasypromosPeer.SECRET, trust = EasypromosIT.trust;
        String config = "/easypromos.conf";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int pages = 10000;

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
                "api.pages=" + pages
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/easypromos-peer";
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
            container.withExtraHost(EasypromosPeer.HOST, "127.0.0.1");
            container.withExtraHost("easypromos-trap.invalid", "127.0.0.1");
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
                stage(container, EasypromosPeer.class);
                stage(container, EasypromosRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Easypromos fixture", failure);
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
                    EasypromosPeer.class.getName(),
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
                    EasypromosRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/easypromos-" + name;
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
