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
package org.apache.seatunnel.e2e.connector.clickup;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpRecoveryProbe;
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
 * Verifies native ClickUp reads through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent literal fixtures cover all thirteen native collections, hidden parent traversal,
 * both List branches, task pages, paired comment cursors and complete committed seven-column rows.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ClickUpIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final String BASE = "/api/v2";
    private static final String W = "901",
            S = "space-one",
            F = "folder-one",
            L = "direct-list",
            FL = "folder-list",
            T = "task-one";
    private static final String EXTRA =
            ",\"extra\":{\"unicode\":\"数据🌏\",\"nullable\":null,\"array\":[false,null,[1,2]],\"integer\":9223372036854775808,\"decimal\":123456789012345678.12345678900}";
    private static String trust, wrongTrust, wrongNameTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust = identity("trusted", ClickUpPeer.HOST);
        wrongTrust = identity("untrusted", ClickUpPeer.HOST);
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
    void exportsEveryOriginalCollectionAndCompleteParentScopesThroughTheRealEngine()
            throws Exception {
        String[] names = {
            "user",
            "team",
            "space",
            "folder",
            "list",
            "task",
            "time_tracking_tags",
            "time_tracking",
            "list_custom_fields",
            "team_custom_fields",
            "space_tags",
            "team_goals",
            "list_comments"
        };
        for (String resource : names) {
            Settings s = new Settings("all-" + resource, resource);
            List<ObjectNode> steps = new ArrayList<>();
            List<JsonNode> wanted = new ArrayList<>();
            String row = entity("native", EXTRA);
            if (resource.equals("user")) {
                steps.add(get("/user", "", "{\"user\":" + row + "}"));
                wanted.add(expected("native", null, null, null, null, null, row));
            } else if (resource.equals("team")) {
                row = entity(W, EXTRA);
                steps.add(array("/team", "teams", row));
                wanted.add(expected(W, null, null, null, null, null, row));
            } else {
                steps.add(teams());
                if (resource.equals("time_tracking_tags")
                        || resource.equals("team_custom_fields")
                        || resource.equals("team_goals")) {
                    row =
                            resource.equals("time_tracking_tags")
                                    ? "{\"name\":\"native\",\"creator\":null,\"fg\":\"#000\",\"bg\":\"#fff\""
                                            + EXTRA
                                            + "}"
                                    : row;
                    steps.add(workspaceLeaf(resource, row));
                    wanted.add(expected("native", W, null, null, null, null, row));
                } else {
                    String space = entity(S, ",\"archived\":false");
                    steps.add(spaces(space));
                    if (resource.equals("space")) {
                        wanted.add(expected(S, W, null, null, null, null, space));
                    } else if (resource.equals("folder")) {
                        row =
                                entity(
                                        F,
                                        ",\"parent_folder\":{\"id\":\"outer-folder\"},\"lists\":[{\"id\":\"embedded-not-a-request\"}]"
                                                + EXTRA);
                        steps.add(folders(row));
                        wanted.add(expected(F, W, S, null, null, null, row));
                    } else if (resource.equals("space_tags")) {
                        row =
                                "{\"name\":\"native\",\"tag_fg\":\"#fff\",\"tag_bg\":\"#000\""
                                        + EXTRA
                                        + "}";
                        steps.add(array("/space/" + S + "/tag", "tags", row));
                        wanted.add(expected("native", W, S, null, null, null, row));
                    } else {
                        steps.add(direct(entity(L, "")));
                        row = nativeLeaf(resource);
                        if (resource.equals("list")) {
                            wanted.add(expected(L, W, S, null, null, null, entity(L, "")));
                        } else {
                            addLeaf(steps, wanted, resource, L, null, row);
                        }
                        steps.add(folders(entity(F, ",\"parent_folder\":null")));
                        steps.add(folderLists(entity(FL, "")));
                        if (resource.equals("list")) {
                            wanted.add(expected(FL, W, S, F, null, null, entity(FL, "")));
                        } else {
                            addLeaf(steps, wanted, resource, FL, F, row);
                        }
                    }
                }
            }
            program(s.name, steps);
            success(run(s));
            consumed(s.name, steps.size());
            assertRows(s.name, wanted);
        }
    }

    @Test
    void encodesEachNativeParentAsOnePathSegmentAndPreservesItsExactScope() throws Exception {
        Settings s = new Settings("encoded-parents", "list");
        String list = entity("L/+ 空", EXTRA);
        program(
                s.name,
                List.of(
                        array("/team", "teams", entity("W/+ 空", "")),
                        array("/team/W%2F%2B%20%E7%A9%BA/space", "spaces", entity("S/+ 空", "")),
                        array("/space/S%2F%2B%20%E7%A9%BA/list", "lists", list),
                        array("/space/S%2F%2B%20%E7%A9%BA/folder", "folders")));
        success(run(s));
        consumed(s.name, 4);
        assertRows(s.name, List.of(expected("L/+ 空", "W/+ 空", "S/+ 空", null, null, null, list)));
    }

    @Test
    void traversesEveryHiddenParentRowAndRetainsTheSameListIdInDifferentSpaces() throws Exception {
        Settings s = new Settings("parent-inventory", "list");
        String same = entity("shared-list", EXTRA);
        program(
                s.name,
                List.of(
                        teams(),
                        spaces(entity("S1", ""), entity("S2", "")),
                        array("/space/S1/list", "lists", same),
                        array("/space/S1/folder", "folders"),
                        array("/space/S2/list", "lists", same),
                        array("/space/S2/folder", "folders")));
        success(run(s));
        consumed(s.name, 6);
        assertRows(
                s.name,
                List.of(
                        expected("shared-list", W, "S1", null, null, null, same),
                        expected("shared-list", W, "S2", null, null, null, same)));
    }

    @Test
    void deduplicatesMovedListsAcrossBothBranchesAndKeepsFolderlessContextNull() throws Exception {
        Settings s = new Settings("moved-list", "task");
        String row = entity(T, EXTRA);
        program(
                s.name,
                List.of(
                        teams(),
                        spaces(entity(S, "")),
                        direct(entity(L, "")),
                        tasks(L, 0, false, true, row),
                        folders(entity(F, "")),
                        folderLists(entity(L, ",\"moved\":true"), entity(FL, "")),
                        tasks(FL, 0, false, true, row)));
        success(run(s));
        consumed(s.name, 7);
        assertRows(
                s.name,
                List.of(
                        expected(T, W, S, null, L, null, row),
                        expected(T, W, S, F, FL, null, row)));
    }

    @Test
    void treatsFoldersAsFlatNativeRowsAndNeverFollowsEmbeddedListsOrParentUrls() throws Exception {
        Settings s = new Settings("flat-folders", "folder");
        String first = entity("F1", ",\"parent_folder\":null,\"lists\":[{\"id\":\"embedded\"}]"),
                second =
                        entity(
                                "F2",
                                ",\"parent_folder\":{\"id\":\"F1\"},\"url\":\"https://clickup-trap.invalid/secret\"");
        program(s.name, List.of(teams(), spaces(entity(S, "")), folders(first, second)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("F1", W, S, null, null, null, first),
                        expected("F2", W, S, null, null, null, second)));
    }

    @Test
    void continuesEmptyAndShortTaskPagesWhenLastPageIsFalse() throws Exception {
        Settings s = new Settings("task-pages", "task");
        String a = entity("A", ""), b = entity("B", "");
        List<ObjectNode> steps = prefix();
        steps.add(tasks(L, 0, false, false));
        steps.add(tasks(L, 1, false, false, a));
        steps.add(tasks(L, 2, false, true, b));
        steps.add(folders());
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 7);
        assertRows(
                s.name,
                List.of(
                        expected("A", W, S, null, L, null, a),
                        expected("B", W, S, null, L, null, b)));
    }

    @Test
    void probesPastAFull100TaskPageWhenLastPageIsAbsentAndPreservesAllRows() throws Exception {
        Settings s = new Settings("task-hundred", "task");
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            String row = entity("T" + i, ",\"date_created\":\"1700000000000\"");
            rows.add(row);
            wanted.add(expected("T" + i, W, S, null, L, null, row));
        }
        List<ObjectNode> steps = prefix();
        steps.add(
                get(
                        "/list/" + L + "/task",
                        "page=0&include_closed=false",
                        body("tasks", rows.toArray(new String[0]))));
        steps.add(tasks(L, 1, false, true));
        steps.add(folders());
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 6);
        assertRows(s.name, wanted);
    }

    @Test
    void honorsExplicitClosedTaskSelectionAndAlwaysDiscoversClosedTasksForTimeHistory()
            throws Exception {
        Settings s = new Settings("closed-tasks", "task");
        s.includeClosed = true;
        String task = entity(T, ",\"status\":{\"type\":\"closed\"}");
        List<ObjectNode> steps = prefix();
        steps.add(tasks(L, 0, true, true, task));
        steps.add(folders());
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 5);
        assertRows(s.name, List.of(expected(T, W, S, null, L, null, task)));
        s = new Settings("closed-time", "time_tracking");
        String tracked = nativeLeaf("time_tracking");
        steps = prefix();
        steps.add(tasks(L, 0, true, true, task));
        steps.add(array("/task/" + T + "/time", "data", tracked));
        steps.add(folders());
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 6);
        assertRows(s.name, List.of(expected("42", W, S, null, L, T, tracked)));
    }

    @Test
    void preservesNullOptionalLabelAndLegacyUserIdentitiesWithoutInventedIds() throws Exception {
        Settings labels = new Settings("nullable-label", "time_tracking_tags");
        String label = "{\"name\":null,\"creator\":null}";
        program(labels.name, List.of(teams(), workspaceLeaf("time_tracking_tags", label)));
        success(run(labels));
        consumed(labels.name, 2);
        assertRows(labels.name, List.of(expected(null, W, null, null, null, null, label)));
        Settings s = new Settings("nullable-time", "time_tracking");
        String group = "{\"user\":null,\"time\":\"0\",\"intervals\":[]}";
        List<ObjectNode> steps = prefix();
        steps.add(tasks(L, 0, true, true, entity(T, "")));
        steps.add(array("/task/" + T + "/time", "data", group));
        steps.add(folders());
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 6);
        assertRows(s.name, List.of(expected(null, W, S, null, L, T, group)));
    }

    @Test
    void paginatesAllListCommentsWithBothBoundaryFieldsAndPreservesTimestampTies()
            throws Exception {
        Settings s = new Settings("comment-ties", "list_comments");
        List<String> first = comments("A", 25, 1000);
        String last = comment("last+/ 空", "1000");
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < first.size(); i++) {
            wanted.add(expected("A" + i, W, S, null, L, null, first.get(i)));
        }
        wanted.add(expected("last+/ 空", W, S, null, L, null, last));
        List<ObjectNode> steps = prefix();
        steps.add(commentStep(null, null, first.toArray(new String[0])));
        steps.add(commentStep("1000", "A24", last));
        steps.add(folders());
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 6);
        assertRows(s.name, wanted);
    }

    @Test
    void percentEncodesAnOpaqueCommentIdAndNeverUsesItAsARequestDestination() throws Exception {
        Settings s = new Settings("comment-encoding", "list_comments");
        List<String> first = comments("E", 24, 1000);
        String id = "https://clickup-trap.invalid/?key=+ 空";
        first.add(comment(id, "1000"));
        List<ObjectNode> steps = prefix();
        steps.add(commentStep(null, null, first.toArray(new String[0])));
        steps.add(commentStep("1000", id));
        steps.add(folders());
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 6);
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < 24; i++) {
            wanted.add(expected("E" + i, W, S, null, L, null, first.get(i)));
        }
        wanted.add(expected(id, W, S, null, L, null, first.get(24)));
        assertRows(s.name, wanted);
    }

    @Test
    void rejectsRepeatedUnorderedAndCyclicCommentContinuationsBeforeEmission() throws Exception {
        List<String> first = comments("A", 25, 1000);
        for (int i = 0; i < 2; i++) {
            List<ObjectNode> steps = prefix();
            steps.add(commentStep(null, null, first.toArray(new String[0])));
            steps.add(
                    commentStep(
                            "1000",
                            "A24",
                            i == 0 ? comment("A24", "1000") : comment("new", "1001")));
            fails(
                    new Settings("bad-comment-page-" + i, "list_comments"),
                    steps,
                    "unordered List comment");
        }
        List<String> second = comments("B", 25, 1000), third = comments("C", 24, 1000);
        third.add(comment("A24", "1000"));
        List<ObjectNode> steps = prefix();
        steps.add(commentStep(null, null, first.toArray(new String[0])));
        steps.add(commentStep("1000", "A24", second.toArray(new String[0])));
        steps.add(commentStep("1000", "B24", third.toArray(new String[0])));
        fails(
                new Settings("comment-cycle", "list_comments"),
                steps,
                "repeated a List comment continuation");
    }

    @Test
    void rejectsInvalidCommentDatesIdsDuplicatesAndOverfullPages() throws Exception {
        List<String> bad =
                List.of(
                        "{\"id\":\"X\"}",
                        comment("X", "-1"),
                        comment("X", "1.5"),
                        comment("X", "9223372036854775808"),
                        "{\"id\":null,\"date\":\"1\"}");
        for (int i = 0; i < bad.size(); i++) {
            List<ObjectNode> steps = prefix();
            steps.add(commentStep(null, null, bad.get(i)));
            fails(new Settings("bad-comment-" + i, "list_comments"), steps, "ClickUp");
        }
        List<ObjectNode> duplicate = prefix();
        duplicate.add(commentStep(null, null, comment("same", "1"), comment("same", "1")));
        fails(new Settings("duplicate-comment", "list_comments"), duplicate, "repeated");
        List<ObjectNode> over = prefix();
        over.add(commentStep(null, null, comments("X", 26, 1).toArray(new String[0])));
        fails(new Settings("over-comments", "list_comments"), over, "invalid array");
    }

    @Test
    void failsMalformedTaskFlagsOversizedTaskPagesAndRepeatedNonemptyPages() throws Exception {
        List<ObjectNode> invalid = prefix();
        invalid.add(
                tasks(L, 0, false, false).put("response", "{\"tasks\":[],\"last_page\":\"true\"}"));
        fails(new Settings("bad-last-page", "task"), invalid, "last_page");
        List<ObjectNode> repeated = prefix();
        repeated.add(tasks(L, 0, false, false, entity(T, "")));
        repeated.add(tasks(L, 1, false, false, entity(T, "")));
        fails(new Settings("repeated-tasks", "task"), repeated, "repeated the preceding page");
        List<String> many = new ArrayList<>();
        for (int i = 0; i < 101; i++) {
            many.add(entity("T" + i, ""));
        }
        List<ObjectNode> over = prefix();
        over.add(tasks(L, 0, false, true, many.toArray(new String[0])));
        fails(new Settings("over-tasks", "task"), over, "invalid array");
    }

    @Test
    void failsMalformedEnvelopesDuplicateJsonFieldsAndNativeIdentities() throws Exception {
        List<String> bad =
                List.of(
                        "[]",
                        "{}",
                        "{\"teams\":null}",
                        "{\"teams\":{}}",
                        "{\"teams\":[],\"teams\":[]}",
                        "{\"teams\":[null]}",
                        "{\"teams\":[{\"id\":1.5}]}",
                        "{\"teams\":[{\"id\":\"..\"}]} ",
                        "{\"teams\":[]} {}");
        for (int i = 0; i < bad.size(); i++) {
            fails(
                    new Settings("bad-envelope-" + i, "team"),
                    List.of(get("/team", "", bad.get(i))),
                    "ClickUp");
        }
    }

    @Test
    void retainsIntegralNativeIdsAboveLongRangeWithoutRounding() throws Exception {
        Settings s = new Settings("numeric-id", "team");
        String row = "{\"id\":9223372036854775808" + EXTRA + "}";
        program(s.name, List.of(array("/team", "teams", row)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name,
                List.of(expected("9223372036854775808", null, null, null, null, null, row)));
    }

    @Test
    void boundsTheWholeHiddenParentInventoryWithTheAcceptedPageBudget() throws Exception {
        Settings s = new Settings("page-budget", "task");
        s.pages = 2;
        fails(s, List.of(teams(), spaces(entity(S, ""))), "max_pages exhausted");
    }

    @Test
    void honorsRetryAfterAndAbsoluteClickUpRateLimitResetWithoutReplayingParents()
            throws Exception {
        Settings s = new Settings("retry-after", "team");
        s.attempts = 2;
        program(s.name, List.of(teams().put("status", 429).put("Retry-After", "1"), teams()));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 1000);
        Settings reset = new Settings("reset-unix", "team");
        reset.attempts = 2;
        program(
                reset.name,
                List.of(teams().put("status", 429).put("reset_after_seconds", 4), teams()));
        success(run(reset));
        consumed(reset.name, 2);
        delayAtLeast(reset.name, 3000);
    }

    @Test
    void retriesTransientReadsWithinTheDeadlineAndDoesNotRetryAuthorizationErrors()
            throws Exception {
        Settings s = new Settings("transient", "team");
        s.attempts = 2;
        program(s.name, List.of(teams().put("status", 503), teams()));
        success(run(s));
        consumed(s.name, 2);
        fails(new Settings("exhausted", "team"), List.of(teams().put("status", 503)), "HTTP 503");
        for (int code : new int[] {400, 401, 403, 404}) {
            Settings denied = new Settings("denied-" + code, "team");
            denied.attempts = 3;
            fails(
                    denied,
                    List.of(
                            teams().put("status", code)
                                    .put("response", "private-provider-message")),
                    "ClickUp");
        }
        s = new Settings("delay-deadline", "team");
        s.attempts = 2;
        s.operation = 2000;
        fails(
                s,
                List.of(teams().put("status", 429).put("Retry-After", "20")),
                "retry delay exceeds request deadline");
    }

    @Test
    void preservesGzipAndRejectsWireDecodedSizeMalformedUtf8AndJsonBeforeRows() throws Exception {
        Settings s = new Settings("gzip", "team");
        String row = entity(W, EXTRA);
        program(s.name, List.of(array("/team", "teams", row).put("mode", "gzip")));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(W, null, null, null, null, null, row)));
        for (String mode : List.of("json", "gzip")) {
            Settings small = new Settings("size-" + mode, "team");
            small.bytes = 1024;
            fails(
                    small,
                    List.of(
                            array(
                                            "/team",
                                            "teams",
                                            entity(W, ",\"text\":\"" + "x".repeat(4096) + "\""))
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        fails(
                new Settings("coding", "team"),
                List.of(teams().put("encoding", "br")),
                "Content-Encoding");
        fails(
                new Settings("broken-json", "team"),
                List.of(teams().put("response", "{broken")),
                "JSON");
        fails(
                new Settings("broken-utf8", "team"),
                List.of(
                        teams().put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '{',
                                                            '"',
                                                            'x',
                                                            '"',
                                                            ':',
                                                            '"',
                                                            (byte) 0xc3,
                                                            (byte) 0x28,
                                                            '"',
                                                            '}'
                                                        }))),
                "UTF-8");
    }

    @Test
    void refusesInvalidSelectionsTokensAndBudgetsBeforeAnyAuthenticatedRequest() throws Exception {
        fails(new Settings("bad-resource", "unknown"), List.of(), "resource");
        Settings s = new Settings("bad-key", "team");
        s.token = "not-a-personal-token";
        fails(s, List.of(), "api_token");
        s = new Settings("zero-pages", "team");
        s.pages = 0;
        fails(s, List.of(), "max_pages");
        s = new Settings("zero-attempts", "team");
        s.attempts = 0;
        fails(s, List.of(), "max_attempts");
        s = new Settings("relative-ca", "team");
        s.trust = "relative.pem";
        fails(s, List.of(), "tls_trust_certificate");
    }

    @Test
    void verifiesCertificateTrustAndHostnameAndRefusesRedirectCredentialForwarding()
            throws Exception {
        Settings ca = new Settings("wrong-ca", "team");
        ca.trust = wrongTrust;
        fails(ca, List.of(), "TLS");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san", "team");
            san.trust = wrongNameTrust;
            fails(san, List.of(), "TLS");
        } finally {
            selectIdentity("trusted");
        }
        fails(
                new Settings("redirect", "team"),
                List.of(teams().put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsContinuousBodyTrafficAndClosesItsSocketAtTheDeadline() throws Exception {
        Settings s = new Settings("deadline", "team");
        s.request = 2000;
        s.operation = 3000;
        fails(s, List.of(teams().put("mode", "trickle")), "ClickUp");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0)),
                end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(end - start < 6000);
        assertRows(s.name, List.of());
    }

    @Test
    void cancelsTheActualEngineJobWithoutPublishingAPartialResponse() throws Exception {
        Settings s = new Settings("cancel", "team");
        program(s.name, List.of(teams().put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/clickup.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
            assertRows(s.name, List.of());
            consumed(s.name, 1);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresAnUnfinishedTaskPageAfterRevalidatingItsParents() throws Exception {
        Settings s = new Settings("task-savepoint", "task");
        String first = entity("first", ""), second = entity("second", "");
        List<ObjectNode> steps = prefix();
        steps.add(tasks(L, 0, false, false, first));
        steps.add(tasks(L, 1, false, true, second).put("mode", "partial"));
        String id = saveBlocked(s, steps);
        List<ObjectNode> restored = prefix();
        restored.add(tasks(L, 1, false, true, second));
        restored.add(folders());
        program("task-restored", restored);
        success(engine.restoreJob("/clickup.conf", id, s.variables()));
        consumed("task-restored", 5);
        assertRows(
                s.name,
                List.of(
                        expected("first", W, S, null, L, null, first),
                        expected("second", W, S, null, L, null, second)));
    }

    @Test
    void restoresTheFolderedBranchWithoutReopeningTheCompletedFolderlessBranch() throws Exception {
        Settings s = new Settings("branch-savepoint", "task");
        String first = entity("first", ""), second = entity("second", "");
        List<ObjectNode> steps = prefix();
        steps.add(tasks(L, 0, false, true, first));
        steps.add(folders(entity(F, "")));
        steps.add(folderLists(entity(L, ",\"moved\":true"), entity(FL, "")));
        steps.add(tasks(FL, 0, false, true, second).put("mode", "partial"));
        String id = saveBlocked(s, steps);
        program(
                "branch-restored",
                List.of(
                        teams(),
                        spaces(entity(S, "")),
                        folders(entity(F, "")),
                        folderLists(entity(L, ",\"moved\":true"), entity(FL, "")),
                        tasks(FL, 0, false, true, second)));
        success(engine.restoreJob("/clickup.conf", id, s.variables()));
        consumed("branch-restored", 5);
        assertRows(
                s.name,
                List.of(
                        expected("first", W, S, null, L, null, first),
                        expected("second", W, S, F, FL, null, second)));
    }

    @Test
    void restoresThePairedCommentCursorWithoutReemittingCommittedComments() throws Exception {
        Settings s = new Settings("comment-savepoint", "list_comments");
        List<String> rows = comments("C", 25, 1000);
        String last = comment("tail", "999");
        List<ObjectNode> steps = prefix();
        steps.add(commentStep(null, null, rows.toArray(new String[0])));
        steps.add(commentStep("1000", "C24", last).put("mode", "partial"));
        String id = saveBlocked(s, steps);
        List<ObjectNode> restore = prefix();
        restore.add(commentStep("1000", "C24", last));
        restore.add(folders());
        program("comment-restored", restore);
        success(engine.restoreJob("/clickup.conf", id, s.variables()));
        consumed("comment-restored", 5);
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            wanted.add(expected("C" + i, W, S, null, L, null, rows.get(i)));
        }
        wanted.add(expected("tail", W, S, null, L, null, last));
        assertRows(s.name, wanted);
    }

    @Test
    void restoresATerminalSourceWithoutAuthenticatedTrafficOrDuplicateCommittedRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint", "team");
        String row = entity(W, EXTRA);
        List<JsonNode> wanted = List.of(expected(W, null, null, null, null, null, row));
        program(s.name, List.of(array("/team", "teams", row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/clickup-terminal.conf", id, s.variables()));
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
                tasks.submit(() -> engine.restoreJob("/clickup-terminal.conf", id, s.variables()));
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
    void serializes32Of33RowsAndRejectsChangedAncestorsRawPagesAndScopedPolicies()
            throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            rows.add(entity("T" + i, ",\"description\":\"synthetic-response-record\""));
        }
        for (String mode :
                List.of("resume", "changed-prefix", "changed-suffix", "changed-parent")) {
            List<String> replay = new ArrayList<>(rows);
            int at = mode.equals("changed-suffix") ? 32 : 0;
            if (mode.equals("changed-prefix") || mode.equals("changed-suffix")) {
                replay.set(at, replay.get(at).replace("T" + at, "CHANGED"));
            }
            List<ObjectNode> steps = prefix();
            steps.add(tasks(L, 0, false, true, rows.toArray(new String[0])));
            List<ObjectNode> restored = prefix();
            if (mode.equals("changed-parent")) {
                restored.set(0, array("/team", "teams", entity(W, ",\"changed\":true")));
            }
            restored.add(tasks(L, 0, false, true, replay.toArray(new String[0])));
            if (mode.equals("resume")) {
                restored.add(folders());
            } else if (mode.equals("changed-parent")) {
                restored = restored.subList(0, 1);
            }
            steps.addAll(restored);
            String name = "reader-" + mode;
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
        }
        program("reader-zero", List.of());
        success(engine.probe("zero"));
        consumed("reader-zero", 0);
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/clickup.conf", id, s.variables()));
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

    private static String entity(String id, String extra) {
        return "{\"id\":\"" + id + "\"" + extra + "}";
    }

    private static String body(String key, String... rows) {
        return "{\"" + key + "\":[" + String.join(",", rows) + "]}";
    }

    private static ObjectNode get(String path, String query, String response) {
        return JSON.createObjectNode()
                .put("path", BASE + path)
                .put("query", query)
                .put("response", response);
    }

    private static ObjectNode array(String path, String key, String... rows) {
        return get(path, "", body(key, rows));
    }

    private static ObjectNode teams() {
        return array("/team", "teams", entity(W, ""));
    }

    private static ObjectNode spaces(String... rows) {
        return array("/team/" + W + "/space", "spaces", rows);
    }

    private static ObjectNode direct(String... rows) {
        return array("/space/" + S + "/list", "lists", rows);
    }

    private static ObjectNode folders(String... rows) {
        return array("/space/" + S + "/folder", "folders", rows);
    }

    private static ObjectNode folderLists(String... rows) {
        return array("/folder/" + F + "/list", "lists", rows);
    }

    private static List<ObjectNode> prefix() {
        return new ArrayList<>(List.of(teams(), spaces(entity(S, "")), direct(entity(L, ""))));
    }

    private static ObjectNode tasks(
            String list, int page, boolean closed, boolean last, String... rows) {
        return get(
                "/list/" + list + "/task",
                "page=" + page + "&include_closed=" + closed,
                "{\"tasks\":[" + String.join(",", rows) + "],\"last_page\":" + last + "}");
    }

    private static String comment(String id, String date) {
        return "{\"id\":"
                + JSON.getNodeFactory().textNode(id)
                + ",\"date\":\""
                + date
                + "\",\"comment\":[{\"text\":\"原生🌏\"}],\"resolved\":false}";
    }

    private static List<String> comments(String prefix, int count, long date) {
        List<String> result = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            result.add(comment(prefix + i, Long.toString(date)));
        }
        return result;
    }

    private static ObjectNode commentStep(String date, String id, String... rows) {
        return get(
                "/list/" + L + "/comment",
                date == null
                        ? ""
                        : "start="
                                + date
                                + "&start_id="
                                + URLEncoder.encode(id, StandardCharsets.UTF_8)
                                        .replace("+", "%20")
                                        .replace("*", "%2A"),
                body("comments", rows));
    }

    private static ObjectNode workspaceLeaf(String resource, String row) {
        String path =
                resource.equals("time_tracking_tags")
                        ? "/time_entries/tags"
                        : resource.equals("team_custom_fields") ? "/field" : "/goal";
        String key =
                resource.equals("time_tracking_tags")
                        ? "data"
                        : resource.equals("team_custom_fields") ? "fields" : "goals";
        return array("/team/" + W + path, key, row);
    }

    private static String nativeLeaf(String resource) {
        if (resource.equals("time_tracking")) {
            return "{\"user\":{\"id\":42,\"username\":null},\"time\":\"9223372036854775808\",\"intervals\":[{\"id\":\"interval-one\",\"start\":\"1700000000000\",\"end\":null,\"time\":\"0\"}]"
                    + EXTRA
                    + "}";
        }
        if (resource.equals("list_comments")) {
            return comment("native", "1700000000000");
        }
        return entity(resource.equals("task") ? T : "native", EXTRA);
    }

    private static void addLeaf(
            List<ObjectNode> steps,
            List<JsonNode> wanted,
            String resource,
            String list,
            String folder,
            String row)
            throws IOException {
        if (resource.equals("task")) {
            steps.add(tasks(list, 0, false, true, row));
            wanted.add(expected(T, W, S, folder, list, null, row));
        } else if (resource.equals("time_tracking")) {
            steps.add(tasks(list, 0, true, true, entity(T, "")));
            steps.add(array("/task/" + T + "/time", "data", row));
            wanted.add(expected("42", W, S, folder, list, T, row));
        } else {
            String suffix = resource.equals("list_custom_fields") ? "/field" : "/comment",
                    key = resource.equals("list_custom_fields") ? "fields" : "comments";
            steps.add(array("/list/" + list + suffix, key, row));
            wanted.add(expected("native", W, S, folder, list, null, row));
        }
    }

    private static JsonNode expected(
            String id,
            String workspace,
            String space,
            String folder,
            String list,
            String task,
            String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("id", id)
                        .put("workspace_id", workspace)
                        .put("space_id", space)
                        .put("folder_id", folder)
                        .put("list_id", list)
                        .put("task_id", task);
        row.set("data", JSON.readTree(payload));
        return row;
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 7, line);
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
        return engine.executeJob("/clickup.conf", jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(ClickUpPeer.TOKEN), "data API key leaked");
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
                                ClickUpPeer.PASSWORD,
                                "-keypass",
                                ClickUpPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, ClickUpPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/clickup-peer/" + name + ".pem";
    }

    /**
     * Synthetic job settings with explicit paging and transport limits.
     *
     * <p>Each invocation passes a fresh argument array to the real engine container.
     */
    private static final class Settings {
        final String name;
        final String resource;
        String trust = ClickUpIT.trust;
        String token = ClickUpPeer.TOKEN;
        int request = 60000;
        int operation = 70000;
        int attempts = 1;
        int bytes = 8388608;
        int pages = 10000;
        boolean includeClosed;

        Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        String[] variables() {
            List<String> values =
                    new ArrayList<>(
                            List.of(
                                    "api.output=" + name,
                                    "api.resource=" + resource,
                                    "api.token=" + token,
                                    "api.certificate=" + trust,
                                    "api.read_timeout=" + request,
                                    "api.deadline=" + operation,
                                    "api.attempts=" + attempts,
                                    "api.bytes=" + bytes,
                                    "api.pages=" + pages,
                                    "api.include_closed=" + includeClosed));
            return values.toArray(new String[0]);
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/clickup-peer";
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
            container.withExtraHost(ClickUpPeer.HOST, "127.0.0.1");
            container.withExtraHost("clickup-trap.invalid", "127.0.0.1");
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
                stage(container, ClickUpPeer.class);
                stage(container, ClickUpRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java ClickUp fixture", failure);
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
                    ClickUpPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/clickup.conf",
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
                            + "/starter/seatunnel-starter.jar:"
                            + SEATUNNEL_HOME
                            + "/lib/*:"
                            + SEATUNNEL_HOME
                            + "/connectors/*",
                    ClickUpRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/clickup-" + name;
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
