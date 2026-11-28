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
package org.apache.seatunnel.e2e.connector.clockify;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.clockify.ClockifyRecoveryProbe;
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
 * Verifies native Clockify workspace reads through the real Java 11 Zeta engine.
 *
 * <p>Independent literal HTTPS fixtures validate each route, key, pagination and parent scope
 * before committed full rows are compared as a multiset. No production resource table is used to
 * build fixtures.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ClockifyIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final String EXTRA =
            ",\"extra\":{\"unicode\":\"数据🌏\",\"nullable\":null,\"array\":[false,null,[1,2]],\"integer\":9223372036854775808,\"decimal\":123456789012345678.12345678900}";
    private static String trust, wrongTrust, wrongNameTrust, regionalTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust = identity("trusted", ClockifyPeer.HOST);
        wrongTrust = identity("untrusted", ClockifyPeer.HOST);
        wrongNameTrust = identity("wrong-name", "unrelated.invalid");
        regionalTrust = identity("regional", ClockifyPeer.REGIONAL_HOST);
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

    private static final String WORKSPACE = "workspace-A";
    private static final String U1 = "inactive-user";
    private static final String U2 = "limited-user";
    private static final String P1 = "active-project";
    private static final String P2 = "archived-project";
    private static final String USERS = "/users";
    private static final String PROJECTS = "/projects";
    private static final String GROUPS = "/user-groups";

    @Test
    void readsAllSevenResourcesWithNativeSelectorsAndCompletePayloads() throws Exception {
        Settings s =
                new Settings(
                        "all-seven",
                        "users",
                        "projects",
                        "clients",
                        "tags",
                        "user_groups",
                        "time_entries",
                        "tasks");
        String u1 = record(U1, "\"status\":\"INACTIVE\",\"activeWorkspace\":\"other-workspace\"");
        String u2 = record(U2, "\"status\":\"ACTIVE\"");
        String p1 = record(P1, "\"archived\":false"), p2 = record(P2, "\"archived\":true");
        String running =
                time(
                        U1,
                        "running",
                        "\"start\":\"2026-01-01T00:00:00Z\",\"end\":null,\"duration\":null");
        String pause =
                record(
                        "break",
                        "\"userId\":\"" + U1 + "\",\"type\":\"BREAK\",\"timeInterval\":null");
        String completed =
                time(
                        U2,
                        "finished",
                        "\"start\":\"2026-01-01T00:00:00Z\",\"end\":\"2026-01-01T01:00:00Z\",\"duration\":\"PT1H\"");
        String a1 = task(P1, "active-1", "ACTIVE"), d1 = task(P1, "done-1", "DONE");
        String a2 = task(P2, "active-2", "ACTIVE"), d2 = task(P2, "done-2", "DONE");
        String c1 = archived("client-a", false), c2 = archived("client-b", true);
        String t1 = archived("tag-a", false), t2 = archived("tag-b", true);
        String group = record("group", "\"name\":\"Ops 时间\",\"userIds\":[\"" + U1 + "\"]");
        program(
                s.name,
                List.of(
                        users(1, 50, false, "true", u1),
                        page(times(U1), 1, 50, "true", running, pause),
                        users(1, 50, true, "true", u2),
                        page(times(U2), 1, 50, "true", completed),
                        page(PROJECTS, 1, 50, "true", p1, p2),
                        tasks(P1, 1, 50, true, "true", a1),
                        tasks(P1, 1, 50, false, "true", a1, d1),
                        tasks(P2, 1, 50, true, "true", a2),
                        tasks(P2, 1, 50, false, "true", d2),
                        archive("/clients", 1, 50, false, "true", c1),
                        archive("/clients", 1, 50, true, "true", c1, c2),
                        archive("/tags", 1, 50, false, "true", t1),
                        archive("/tags", 1, 50, true, "true", t1, t2),
                        page(GROUPS, 1, 50, "true", group)));
        success(run(s));
        consumed(s.name, 14);
        assertRows(
                s.name,
                List.of(
                        expected("users", U1, null, WORKSPACE, u1),
                        expected("users", U2, null, WORKSPACE, u2),
                        expected("projects", P1, null, WORKSPACE, p1),
                        expected("projects", P2, null, WORKSPACE, p2),
                        expected("time_entries", "running", U1, WORKSPACE, running),
                        expected("time_entries", "break", U1, WORKSPACE, pause),
                        expected("time_entries", "finished", U2, WORKSPACE, completed),
                        expected("tasks", "active-1", P1, WORKSPACE, a1),
                        expected("tasks", "done-1", P1, WORKSPACE, d1),
                        expected("tasks", "active-2", P2, WORKSPACE, a2),
                        expected("tasks", "done-2", P2, WORKSPACE, d2),
                        expected("clients", "client-a", null, WORKSPACE, c1),
                        expected("clients", "client-b", null, WORKSPACE, c2),
                        expected("tags", "tag-a", null, WORKSPACE, t1),
                        expected("tags", "tag-b", null, WORKSPACE, t2),
                        expected("user_groups", "group", null, WORKSPACE, group)));
    }

    @Test
    void advancesEmptyAndShortFalsePagesAndStopsOnAFullTruePage() throws Exception {
        Settings s = new Settings("known-continuation", "user_groups");
        s.pageSize = 1;
        String first = record("first", "\"name\":\"first\"");
        String last = record("last", "\"name\":\"last\"");
        program(
                s.name,
                List.of(
                        page(GROUPS, 1, 1, "false"),
                        page(GROUPS, 2, 1, "FaLsE", first),
                        page(GROUPS, 3, 1, "TrUe", last)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("user_groups", "first", null, WORKSPACE, first),
                        expected("user_groups", "last", null, WORKSPACE, last)));
    }

    @Test
    void keepsReadingNonemptyShortPagesWhenLastPageIsAbsent() throws Exception {
        Settings s = new Settings("missing-header", "user_groups");
        s.pageSize = 150;
        String first = record("short-1", "\"name\":\"a\"");
        String second = record("short-2", "\"name\":\"b\"");
        program(
                s.name,
                List.of(
                        page(GROUPS, 1, 150, null, first),
                        page(GROUPS, 2, 150, null, second),
                        page(GROUPS, 3, 150, null)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("user_groups", "short-1", null, WORKSPACE, first),
                        expected("user_groups", "short-2", null, WORKSPACE, second)));
    }

    @Test
    void readsAPageLargerThanOneHundredWithoutInventingASecondPage() throws Exception {
        Settings s = new Settings("large-native-page", "user_groups");
        s.pageSize = 101;
        List<String> records = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < 101; i++) {
            String id = "group-" + i;
            String row = record(id, "\"name\":\"Group " + i + "\"");
            records.add(row);
            wanted.add(expected("user_groups", id, null, WORKSPACE, row));
        }
        program(s.name, List.of(page(GROUPS, 1, 101, "true", records.toArray(new String[0]))));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, wanted);
    }

    @Test
    void traversesAllHiddenUserPagesAndResetsTheChildPageForEachParent() throws Exception {
        Settings s = new Settings("hidden-users", "time_entries");
        s.limited = false;
        s.pageSize = 1;
        String u1 = record(U1, "\"status\":\"INACTIVE\"");
        String u2 = record(U2, "\"status\":\"ACTIVE\"");
        String first = time(U1, "first", "\"duration\":\"PT1H30M\"");
        String second = time(U1, "second", "\"duration\":\"PT2M\"");
        String third = time(U2, "third", "\"duration\":null");
        program(
                s.name,
                List.of(
                        users(1, 1, false, "false", u1),
                        page(times(U1), 1, 1, "false", first),
                        page(times(U1), 2, 1, "true", second),
                        users(2, 1, false, "true", u2),
                        page(times(U2), 1, 1, "true", third)));
        success(run(s));
        consumed(s.name, 5);
        assertRows(
                s.name,
                List.of(
                        expected("time_entries", "first", U1, WORKSPACE, first),
                        expected("time_entries", "second", U1, WORKSPACE, second),
                        expected("time_entries", "third", U2, WORKSPACE, third)));
    }

    @Test
    void resetsTaskStatusAndPageCoordinatesForEveryHiddenProject() throws Exception {
        Settings s = new Settings("hidden-projects", "tasks");
        s.pageSize = 1;
        String active = task(P1, "active", "ACTIVE"), done = task(P2, "done", "DONE");
        program(
                s.name,
                List.of(
                        page(PROJECTS, 1, 1, "false", record(P1, "\"archived\":false")),
                        tasks(P1, 1, 1, true, "false"),
                        tasks(P1, 2, 1, true, "true", active),
                        tasks(P1, 1, 1, false, "true"),
                        page(PROJECTS, 2, 1, "true", record(P2, "\"archived\":true")),
                        tasks(P2, 1, 1, true, "true"),
                        tasks(P2, 1, 1, false, "true", done)));
        success(run(s));
        consumed(s.name, 7);
        assertRows(
                s.name,
                List.of(
                        expected("tasks", "active", P1, WORKSPACE, active),
                        expected("tasks", "done", P2, WORKSPACE, done)));
    }

    @Test
    void readsTheLimitedAccountPassEvenWhenTheDefaultUserListIsEmpty() throws Exception {
        Settings s = new Settings("limited-after-empty", "time_entries");
        String entry = time(U2, "limited-time", "\"duration\":\"PT3M\"");
        program(
                s.name,
                List.of(
                        users(1, 50, false, "true"),
                        users(1, 50, true, "true", record(U2, "\"status\":\"ACTIVE\"")),
                        page(times(U2), 1, 50, "true", entry)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("time_entries", "limited-time", U2, WORKSPACE, entry)));
    }

    @Test
    void validatesWorkspaceEchoAndBothChildParentEchoesBeforePublication() throws Exception {
        Settings workspace = new Settings("foreign-workspace", "projects");
        fails(
                workspace,
                List.of(
                        page(
                                PROJECTS,
                                1,
                                50,
                                "true",
                                object(
                                        "\"id\":\"project\",\"workspaceId\":\"another-workspace\""))),
                "workspaceId");
        Settings user = new Settings("foreign-user", "time_entries");
        user.limited = false;
        fails(
                user,
                List.of(
                        users(1, 50, false, "true", record(U1, "\"status\":\"INACTIVE\"")),
                        page(times(U1), 1, 50, "true", time(U2, "entry", "\"duration\":null"))),
                "userId");
        Settings project = new Settings("foreign-project", "tasks");
        fails(
                project,
                List.of(
                        page(PROJECTS, 1, 50, "true", record(P1, "\"archived\":false")),
                        tasks(P1, 1, 50, true, "true", task(P2, "bad-task", "ACTIVE"))),
                "projectId");
        assertRows(workspace.name, List.of());
        assertRows(user.name, List.of());
        assertRows(project.name, List.of());
    }

    @Test
    void rejectsMalformedLastPageHeadersAndBoundsASequenceOfEmptyContinuations() throws Exception {
        Settings invalid = new Settings("bad-last-page", "user_groups");
        fails(invalid, List.of(page(GROUPS, 1, 50, "maybe")), "Last-Page");
        Settings duplicate = new Settings("duplicate-last-page", "user_groups");
        ObjectNode response = page(GROUPS, 1, 50, null);
        response.putArray("last").add("true").add("false");
        fails(duplicate, List.of(response), "Last-Page");
        Settings noProgress = new Settings("empty-page-budget", "user_groups");
        noProgress.requests = 2;
        fails(
                noProgress,
                List.of(page(GROUPS, 1, 50, "false"), page(GROUPS, 2, 50, "false")),
                "max_requests");
        assertRows(noProgress.name, List.of());
    }

    @Test
    void rejectsDuplicateIdentitiesWithinAndAcrossAdjacentPages() throws Exception {
        String row = record("repeat", "\"name\":\"first\"");
        Settings same = new Settings("duplicate-same-page", "user_groups");
        fails(same, List.of(page(GROUPS, 1, 50, "true", row, row)), "identity repeated");
        Settings adjacent = new Settings("duplicate-adjacent-pages", "user_groups");
        fails(
                adjacent,
                List.of(page(GROUPS, 1, 50, null, row), page(GROUPS, 2, 50, null, row)),
                "identity repeated");
    }

    @Test
    void rejectsUnexpectedStatusTypesAndNativeShapes() throws Exception {
        Settings archive = new Settings("malformed-archive", "tags");
        fails(
                archive,
                List.of(
                        archive(
                                "/tags",
                                1,
                                50,
                                false,
                                "true",
                                record("tag", "\"archived\":\"false\""))),
                "archived status");
        Settings task = new Settings("unknown-task-status", "tasks");
        fails(
                task,
                List.of(
                        page(PROJECTS, 1, 50, "true", record(P1, "\"archived\":false")),
                        tasks(P1, 1, 50, true, "true", task(P1, "task", "UNKNOWN"))),
                "task status");
        Settings shape = new Settings("wrong-root", "user_groups");
        fails(shape, List.of(request(GROUPS, 1, 50, "{\"items\":[]}")), "response array");
        Settings badId = new Settings("invalid-record-id", "user_groups");
        fails(
                badId,
                List.of(page(GROUPS, 1, 50, "true", object("\"id\":\"../untrusted\""))),
                "record ID");
        Settings width = new Settings("provider-width", "user_groups");
        width.pageSize = 1;
        fails(
                width,
                List.of(
                        page(
                                GROUPS,
                                1,
                                1,
                                "true",
                                record("group1", "\"name\":\"g1\""),
                                record("group2", "\"name\":\"g2\""))),
                "page_size");
    }

    @Test
    void deniesUnauthorizedForbiddenAndMissingReadsWithoutDroppingTheScope() throws Exception {
        for (int status : List.of(401, 403, 404)) {
            Settings s = new Settings("provider-" + status, "time_entries");
            s.limited = false;
            s.attempts = 4;
            fails(
                    s,
                    List.of(
                            users(1, 50, false, "true", record(U1, "\"status\":\"INACTIVE\"")),
                            error(times(U1), status)),
                    "HTTP " + status);
            assertRows(s.name, List.of());
        }
    }

    @Test
    void honorsRetryAfterAndBoundsTransientReadAttempts() throws Exception {
        Settings s = new Settings("rate-retry", "user_groups");
        s.attempts = 3;
        String row = record("g", "\"name\":\"g\"");
        program(
                s.name,
                List.of(
                        error(GROUPS, 429).put("Retry-After", "2"),
                        error(GROUPS, 503).put("Retry-After", "0"),
                        page(GROUPS, 1, 50, "true", row)));
        success(run(s));
        consumed(s.name, 3);
        delayAtLeast(s.name, 2000);
        assertRows(s.name, List.of(expected("user_groups", "g", null, WORKSPACE, row)));
        Settings exhausted = new Settings("http-exhausted", "user_groups");
        exhausted.attempts = 2;
        fails(exhausted, List.of(error(GROUPS, 500), error(GROUPS, 500)), "retry budget exhausted");
        Settings tooLong = new Settings("rate-deadline", "user_groups");
        tooLong.attempts = 4;
        tooLong.timeout = 2300;
        fails(
                tooLong,
                List.of(error(GROUPS, 429).put("Retry-After", "3600")),
                "retry delay exceeds");
    }

    @Test
    void pacesAllRequestsAndAcceptsAnExpressibleFreeWorkspaceInterval() throws Exception {
        Settings paced = new Settings("local-pacing", "user_groups");
        paced.interval = 160;
        program(paced.name, List.of(page(GROUPS, 1, 50, "false"), page(GROUPS, 2, 50, "true")));
        success(run(paced));
        consumed(paced.name, 2);
        delayAtLeast(paced.name, 140);
        Settings free = new Settings("free-workspace-config", "user_groups");
        free.interval = 120000;
        free.timeout = 150000;
        program(free.name, List.of(page(GROUPS, 1, 50, "true")));
        success(run(free));
        consumed(free.name, 1);
        Settings infeasible = new Settings("interval-exceeds-timeout", "user_groups");
        infeasible.interval = 120000;
        infeasible.timeout = 30000;
        fails(infeasible, List.of(), "min_request_interval_ms");
    }

    @Test
    void selectsTheDocumentedRegionalHostAndKeepsTheKeyOffRedirects() throws Exception {
        selectIdentity("regional");
        Settings regional = new Settings("regional-api", "user_groups");
        regional.region = "euc1";
        regional.certificate = regionalTrust;
        String row = record("regional-group", "\"name\":\"regional\"");
        program(
                regional.name,
                List.of(page(GROUPS, 1, 50, "true", row).put("host", ClockifyPeer.REGIONAL_HOST)));
        success(run(regional));
        consumed(regional.name, 1);
        assertRows(
                regional.name,
                List.of(expected("user_groups", "regional-group", null, WORKSPACE, row)));
        selectIdentity("trusted");
        Settings redirect = new Settings("redirect-trap", "user_groups");
        fails(redirect, List.of(error(GROUPS, 302).put("mode", "redirect")), "HTTP 302");
    }

    @Test
    void requiresBothCertificateTrustAndMatchingHostname() throws Exception {
        Settings ca = new Settings("wrong-ca", "user_groups");
        ca.certificate = wrongTrust;
        fails(ca, List.of(), "TLS certificate");
        selectIdentity("wrong-name");
        Settings host = new Settings("wrong-host", "user_groups");
        host.certificate = wrongNameTrust;
        fails(host, List.of(), "TLS certificate");
    }

    @Test
    void validatesGzipDecodedLimitsMediaAndStrictJson() throws Exception {
        String row = record("group", "\"name\":\"compressed\"");
        Settings gzip = new Settings("negotiated-gzip", "user_groups");
        program(gzip.name, List.of(page(GROUPS, 1, 50, "true", row).put("mode", "gzip")));
        success(run(gzip));
        consumed(gzip.name, 1);
        assertRows(gzip.name, List.of(expected("user_groups", "group", null, WORKSPACE, row)));
        Settings limit = new Settings("gzip-decoded-size", "user_groups");
        limit.bytes = 1024;
        fails(
                limit,
                List.of(
                        page(
                                        GROUPS,
                                        1,
                                        50,
                                        "true",
                                        record("group", "\"detail\":\"" + "x".repeat(2048) + "\""))
                                .put("mode", "gzip")),
                "max_response_bytes");
        fails(
                new Settings("unsupported-encoding", "user_groups"),
                List.of(page(GROUPS, 1, 50, "true").put("encoding", "br")),
                "compression");
        fails(
                new Settings("unexpected-type", "user_groups"),
                List.of(page(GROUPS, 1, 50, "true").put("mime", "text/plain")),
                "Content-Type");
        fails(
                new Settings("invalid-utf8", "user_groups"),
                List.of(
                        page(GROUPS, 1, 50, "true")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "invalid UTF-8");
        fails(
                new Settings("trailing-json", "user_groups"),
                List.of(request(GROUPS, 1, 50, "[] null")),
                "invalid UTF-8 JSON");
        fails(
                new Settings("duplicate-json-field", "user_groups"),
                List.of(request(GROUPS, 1, 50, "[{\"id\":\"a\",\"id\":\"b\"}]")),
                "invalid UTF-8 JSON");
    }

    @Test
    void validatesResourceRegionWorkspaceAndWidthsBeforeAnyNetworkUse() throws Exception {
        Settings invalidWorkspace = new Settings("invalid-workspace", "users");
        invalidWorkspace.workspace = "../other";
        fails(invalidWorkspace, List.of(), "workspace_id");
        Settings invalidRegion = new Settings("invalid-region", "users");
        invalidRegion.region = "unknown";
        fails(invalidRegion, List.of(), "region");
        Settings invalidWidth = new Settings("invalid-width", "users");
        invalidWidth.pageSize = 5001;
        fails(invalidWidth, List.of(), "page_size");
        fails(new Settings("no-resources"), List.of(), "resources");
        fails(new Settings("duplicate-resources", "users", "users"), List.of(), "resources");
    }

    @Test
    void enforcesTheDeadlineDespiteContinuouslyArrivingBytes() throws Exception {
        Settings s = new Settings("request-deadline", "user_groups");
        s.timeout = 2200;
        s.attempts = 2;
        fails(
                s,
                List.of(
                        page(GROUPS, 1, 50, "true", record("g", "\"name\":\"g\""))
                                .put("mode", "trickle")),
                "deadline");
        Awaitility.await()
                .atMost(8, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        assertRows(s.name, List.of());
    }

    @Test
    void cancelsAnActiveRealEngineChildRequestAndClosesThePeerSocket() throws Exception {
        Settings s = new Settings("active-cancel", "time_entries");
        s.limited = false;
        program(
                s.name,
                List.of(
                        users(1, 50, false, "true", record(U1, "\"status\":\"INACTIVE\"")),
                        page(times(U1), 1, 50, "true", time(U1, "running", "\"duration\":null"))
                                .put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.config, id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(8, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
        } finally {
            if (!running.isDone()) {
                running.cancel(true);
            }
        }
        consumed(s.name, 2);
        assertRows(s.name, List.of());
    }

    @Test
    void restoresTheSecondPageWithoutRequestingTheCompletedFirstPage() throws Exception {
        Settings s = new Settings("page-savepoint", "user_groups");
        String first = record("first", "\"name\":\"first\"");
        String second = record("second", "\"name\":\"second\"");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page(GROUPS, 1, 50, "false", first),
                                page(GROUPS, 2, 50, "true", second).put("mode", "partial")));
        program("page-restored", List.of(page(GROUPS, 2, 50, "true", second)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("page-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("user_groups", "first", null, WORKSPACE, first),
                        expected("user_groups", "second", null, WORKSPACE, second)));
    }

    @Test
    void restoresTheNextChildWithoutReissuingItsHiddenParentPageOrPriorSibling() throws Exception {
        Settings s = new Settings("parent-savepoint", "time_entries");
        s.limited = false;
        String first = time(U1, "time-1", "\"duration\":\"PT1M\"");
        String second = time(U2, "time-2", "\"duration\":null");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                users(
                                        1,
                                        50,
                                        false,
                                        "true",
                                        record(U1, "\"status\":\"INACTIVE\""),
                                        record(U2, "\"status\":\"ACTIVE\"")),
                                page(times(U1), 1, 50, "true", first),
                                page(times(U2), 1, 50, "true", second).put("mode", "partial")));
        program("parent-restored", List.of(page(times(U2), 1, 50, "true", second)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("parent-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("time_entries", "time-1", U1, WORKSPACE, first),
                        expected("time_entries", "time-2", U2, WORKSPACE, second)));
    }

    @Test
    void restoresAProjectDonePartitionWithoutRepeatingItsActivePartition() throws Exception {
        Settings s = new Settings("task-variant-savepoint", "tasks");
        String active = task(P1, "active", "ACTIVE"), done = task(P1, "done", "DONE");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page(PROJECTS, 1, 50, "true", record(P1, "\"archived\":true")),
                                tasks(P1, 1, 50, true, "true", active),
                                tasks(P1, 1, 50, false, "true", done).put("mode", "partial")));
        program("task-variant-restored", List.of(tasks(P1, 1, 50, false, "true", done)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("task-variant-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("tasks", "active", P1, WORKSPACE, active),
                        expected("tasks", "done", P1, WORKSPACE, done)));
    }

    @Test
    void restoresATerminalSourceWithoutMakingAnyRequestsOrRepeatingCommittedRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint", "user_groups");
        String row = record("terminal", "\"name\":\"group\"");
        List<JsonNode> wanted = List.of(expected("user_groups", "terminal", null, WORKSPACE, row));
        program(s.name, List.of(page(GROUPS, 1, 50, "true", row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/clockify-terminal.conf", id, s.variables()));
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
                tasks.submit(() -> engine.restoreJob("/clockify-terminal.conf", id, s.variables()));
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
    void replaysOnlyThePackagedReaderSuffixAndDetectsChangedFilteredDataAndHeaders()
            throws Exception {
        List<String> records = new ArrayList<>();
        for (int i = 1; i <= 33; i++) {
            records.add(archived("client-" + i, false));
        }
        records.add(archived("filtered", true));
        for (String mode : List.of("resume", "changed", "changed-filtered", "changed-header")) {
            List<String> replay = new ArrayList<>(records);
            if (mode.equals("changed")) {
                replay.set(0, archived("changed", false));
            }
            if (mode.equals("changed-filtered")) {
                replay.set(33, archived("changed-filtered", true));
            }
            String name = "reader-" + mode;
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    archive(
                                            "/clients",
                                            1,
                                            50,
                                            false,
                                            "true",
                                            records.toArray(new String[0])),
                                    archive(
                                            "/clients",
                                            1,
                                            50,
                                            false,
                                            mode.equals("changed-header") ? "false" : "true",
                                            replay.toArray(new String[0]))));
            if (mode.equals("resume")) {
                steps.add(archive("/clients", 1, 50, true, "true"));
            }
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
                tasks.submit(() -> engine.executeJob(s.config, id, s.variables()));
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

    private static String object(String fields) {
        return "{" + fields + EXTRA + "}";
    }

    private static String record(String id, String fields) {
        return object("\"id\":\"" + id + "\",\"workspaceId\":\"" + WORKSPACE + "\"," + fields);
    }

    private static String archived(String id, boolean value) {
        return record(id, "\"archived\":" + value);
    }

    private static String times(String user) {
        return "/user/" + user + "/time-entries";
    }

    private static String time(String user, String id, String interval) {
        return record(
                id,
                "\"userId\":\""
                        + user
                        + "\",\"timeInterval\":{"
                        + interval
                        + "},\"hourlyRate\":{\"amount\":1234567890.123456789,\"currency\":\"EUR\"}");
    }

    private static String task(String project, String id, String status) {
        return record(
                id,
                "\"projectId\":\""
                        + project
                        + "\",\"status\":\""
                        + status
                        + "\",\"estimate\":\"PT1H45M\"");
    }

    private static ObjectNode page(String suffix, int page, int size, String last, String... rows) {
        ObjectNode response = request(suffix, page, size, array(rows));
        if (last != null) {
            response.put("last", last);
        }
        return response;
    }

    private static ObjectNode request(String suffix, int page, int size, String body) {
        return get("/api/v1/workspaces/" + WORKSPACE + suffix, body)
                .put("query", dimensions(page, size));
    }

    private static String dimensions(int page, int size) {
        return "page=" + page + "&page-size=" + size;
    }

    private static ObjectNode users(
            int page, int size, boolean limited, String last, String... records) {
        return page(USERS, page, size, last, records)
                .put(
                        "query",
                        dimensions(page, size)
                                + "&status=ALL&include-roles=false"
                                + (limited ? "&account-statuses=LIMITED" : ""));
    }

    private static ObjectNode archive(
            String path, int page, int size, boolean archived, String last, String... records) {
        return page(path, page, size, last, records)
                .put("query", dimensions(page, size) + "&archived=" + archived);
    }

    private static ObjectNode tasks(
            String project, int page, int size, boolean active, String last, String... records) {
        return page("/projects/" + project + "/tasks", page, size, last, records)
                .put("query", dimensions(page, size) + "&is-active=" + active);
    }

    private static ObjectNode error(String suffix, int status) {
        return request(suffix, 1, 50, "{\"message\":\"private-provider-message\"}")
                .put("status", status);
    }

    private static String array(String... records) {
        return "[" + String.join(",", records) + "]";
    }

    private static ObjectNode get(String path, String response) {
        return JSON.createObjectNode().put("path", path).put("query", "").put("response", response);
    }

    private static JsonNode expected(
            String resource, String id, String parent, String workspace, String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("record_id", id)
                        .put("workspace_id", workspace)
                        .put("parent_id", parent);
        row.set("payload", JSON.readTree(payload));
        return row;
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 5, line);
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
        return engine.executeJob(settings.config, jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(ClockifyPeer.KEY), "data API key leaked");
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
                                ClockifyPeer.PASSWORD,
                                "-keypass",
                                ClockifyPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, ClockifyPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/clockify-peer/" + name + ".pem";
    }

    /**
     * Configures only synthetic tenant scopes and bounded reads for one real engine job.
     *
     * <p>The ordinary and terminal configurations use identical provider selectors.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String accessKey = ClockifyPeer.KEY, certificate = trust;
        String workspace = WORKSPACE, region = "global";
        boolean limited = true;
        int requests = 10000,
                pageSize = 50,
                attempts = 1,
                timeout = 60000,
                bytes = 8388608,
                interval;
        String config = "/clockify.conf";

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            ArrayNode selection = JSON.createArrayNode();
            for (String resource : resources) {
                selection.add(resource);
            }
            return new String[] {
                "api.output=" + name,
                "api.resources=" + selection,
                "api.key=" + accessKey,
                "api.certificate=" + certificate,
                "api.workspace=" + workspace,
                "api.region=" + region,
                "api.limited=" + limited,
                "api.requests=" + requests,
                "api.page_size=" + pageSize,
                "api.attempts=" + attempts,
                "api.timeout=" + timeout,
                "api.interval=" + interval,
                "api.bytes=" + bytes
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/clockify-peer";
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
            container.withExtraHost(ClockifyPeer.HOST, "127.0.0.1");
            container.withExtraHost(ClockifyPeer.REGIONAL_HOST, "127.0.0.1");
            container.withExtraHost("clockify-trap.invalid", "127.0.0.1");
            for (String name :
                    List.of(
                            "trusted.p12",
                            "wrong-name.p12",
                            "regional.p12",
                            "trusted.pem",
                            "regional.pem",
                            "untrusted.pem",
                            "wrong-name.pem")) {
                container.withCopyFileToContainer(
                        MountableFile.forHostPath(fixtures.resolve(name)), PEER + "/" + name);
            }
            try {
                stage(container, ClockifyPeer.class);
                stage(container, ClockifyRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Clockify fixture", failure);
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
                    ClockifyPeer.class.getName(),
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
                    ClockifyRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/clockify-" + name;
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
