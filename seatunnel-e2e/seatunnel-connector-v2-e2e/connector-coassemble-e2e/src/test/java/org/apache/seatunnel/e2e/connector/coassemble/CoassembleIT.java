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
package org.apache.seatunnel.e2e.connector.coassemble;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.coassemble.CoassembleRecoveryProbe;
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
 * Verifies native Coassemble reads through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent literal provider fixtures assert native course inventory, every course tracking
 * page, repeated learner attempts and complete four-column committed records.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CoassembleIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final String BASE = "/api/v1/headless/";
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
        trust = identity("trusted", CoassemblePeer.HOST);
        wrongTrust = identity("untrusted", CoassemblePeer.HOST);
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
    void exportsCoursesAndEveryTrackingPageWithoutDeduplicatingLearnersOrInventingIds()
            throws Exception {
        Settings s = new Settings("all");
        String c1 = course(101, EXTRA), c2 = course(102, ",\"timeEstimateMinutes\":null");
        String a = tracking("7", "learner-A", EXTRA),
                b = tracking("7", "learner-B", ",\"attempt_count\":2"),
                c = tracking(null, "learner-C", ",\"completed\":null"),
                d = tracking("7", "learner-A", ",\"passed\":false");
        program(
                s.name,
                List.of(
                        courses(2, 0, false, c1, c2),
                        trackings(101, 2, 0, a, b),
                        trackings(101, 2, 1, c),
                        trackings(101, 2, 2),
                        trackings(102, 2, 0, d),
                        trackings(102, 2, 1),
                        courses(2, 1, false)));
        success(run(s));
        consumed(s.name, 7);
        assertRows(
                s.name,
                List.of(
                        expected("courses", "101", null, c1),
                        expected("courses", "102", null, c2),
                        expected("trackings", "7", "101", a),
                        expected("trackings", "7", "101", b),
                        expected("trackings", null, "101", c),
                        expected("trackings", "7", "102", d)));
    }

    @Test
    void readsEveryShortCoursePageUntilExplicitEmptyAndDoesNotFetchUnselectedTrackings()
            throws Exception {
        Settings s = new Settings("short-courses", "courses");
        String a = course(101, ""), b = course(102, "");
        program(
                s.name,
                List.of(courses(2, 0, false, a), courses(2, 1, false, b), courses(2, 2, false)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(expected("courses", "101", null, a), expected("courses", "102", null, b)));
    }

    @Test
    void readsMoreThan100NativeCoursesAndPreservesTheirExactRawValues() throws Exception {
        Settings s = new Settings("hundred-courses", "courses");
        s.pageSize = 100;
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 1; i <= 100; i++) {
            String row = course(i, EXTRA);
            rows.add(row);
            wanted.add(expected("courses", Integer.toString(i), null, row));
        }
        String last = course(101, EXTRA);
        wanted.add(expected("courses", "101", null, last));
        program(
                s.name,
                List.of(
                        courses(100, 0, false, rows.toArray(new String[0])),
                        courses(100, 1, false, last),
                        courses(100, 2, false)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, wanted);
    }

    @Test
    void discoversAllHiddenParentsAndResetsTrackingPageZeroForEachCourse() throws Exception {
        Settings s = new Settings("hidden-parents", "trackings");
        String a = tracking("1", "A", ""), b = "{\"id\":1,\"courseId\":102,\"identifier\":\"A\"}";
        program(
                s.name,
                List.of(
                        courses(2, 0, false, course(101, "")),
                        trackings(101, 2, 0, a),
                        trackings(101, 2, 1),
                        courses(2, 1, false, course(102, "")),
                        trackings(102, 2, 0, b),
                        trackings(102, 2, 1),
                        courses(2, 2, false)));
        success(run(s));
        consumed(s.name, 7);
        assertRows(
                s.name,
                List.of(
                        expected("trackings", "1", "101", a),
                        expected("trackings", "1", "102", b)));
    }

    @Test
    void continuesPastAShortTrackingPageAndNeverTreatsANativeTrackingIdAsAParent()
            throws Exception {
        Settings s = new Settings("short-tracking", "trackings");
        String a = tracking("999", "A", ""), b = tracking("999", "B", "");
        program(
                s.name,
                List.of(
                        courses(2, 0, false, course(101, "")),
                        trackings(101, 2, 0, a),
                        trackings(101, 2, 1, b),
                        trackings(101, 2, 2),
                        courses(2, 1, false)));
        success(run(s));
        consumed(s.name, 5);
        assertRows(
                s.name,
                List.of(
                        expected("trackings", "999", "101", a),
                        expected("trackings", "999", "101", b)));
    }

    @Test
    void appliesTheExplicitDeletedCoursePolicyOnlyToCourseRequests() throws Exception {
        Settings s = new Settings("deleted", "courses", "trackings");
        s.deleted = true;
        String c = course(101, ",\"deleted\":true"), t = tracking("8", "A", "");
        program(
                s.name,
                List.of(
                        courses(2, 0, true, c),
                        trackings(101, 2, 0, t),
                        trackings(101, 2, 1),
                        courses(2, 1, true)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(
                s.name,
                List.of(expected("courses", "101", null, c), expected("trackings", "8", "101", t)));
    }

    @Test
    void retainsNullTrackingIdsOptionalCourseIdsFalseValuesAndAllAttemptMultiplicity()
            throws Exception {
        Settings s = new Settings("tracking-identities", "trackings");
        String a =
                "{\"id\":null,\"identifier\":\"A\",\"completed\":null,\"passed\":false,\"total_time\":0}";
        String b = "{\"identifier\":\"B\",\"commenced\":null,\"progress_percent\":0}";
        program(
                s.name,
                List.of(
                        courses(2, 0, false, course(101, "")),
                        trackings(101, 2, 0, a, b),
                        trackings(101, 2, 1),
                        courses(2, 1, false)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(
                s.name,
                List.of(
                        expected("trackings", null, "101", a),
                        expected("trackings", null, "101", b)));
    }

    @Test
    void neverFollowsEmbeddedCourseImageEmbedOrLearnerLinks() throws Exception {
        Settings s = new Settings("embedded-links", "courses");
        String row =
                course(
                        101,
                        ",\"thumbnail\":\"https://coassemble-trap.invalid/secret\",\"embed\":\"https://coassemble-trap.invalid/course\",\"screens\":[{\"id\":\"screen\",\"content\":{\"url\":\"https://coassemble-trap.invalid/image\"}}]"
                                + EXTRA);
        program(s.name, List.of(courses(2, 0, false, row), courses(2, 1, false)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("courses", "101", null, row)));
    }

    @Test
    void treatsEmptyCourseInventoryAndEmptyChildCollectionsAsSuccessfulTerminalReads()
            throws Exception {
        Settings empty = new Settings("empty");
        program(empty.name, List.of(courses(2, 0, false)));
        success(run(empty));
        consumed(empty.name, 1);
        assertRows(empty.name, List.of());
        Settings child = new Settings("empty-child", "trackings");
        program(
                child.name,
                List.of(
                        courses(2, 0, false, course(101, "")),
                        trackings(101, 2, 0),
                        courses(2, 1, false)));
        success(run(child));
        consumed(child.name, 3);
        assertRows(child.name, List.of());
    }

    @Test
    void rejectsWrongEnvelopesInvalidCourseIdsDuplicateCoursesAndOverfullPagesBeforeRows()
            throws Exception {
        List<String> bad =
                List.of(
                        "{}",
                        "{\"data\":[]}",
                        "null",
                        "[null]",
                        "[{\"id\":\"101\"}]",
                        "[{\"id\":0}]",
                        "[{\"id\":-1}]",
                        "[{\"id\":1.5}]");
        for (int i = 0; i < bad.size(); i++) {
            fails(
                    new Settings("bad-course-" + i, "courses"),
                    List.of(courses(2, 0, false).put("response", bad.get(i))),
                    "Coassemble");
        }
        fails(
                new Settings("duplicate-course", "courses"),
                List.of(courses(2, 0, false, course(101, ""), course(101, EXTRA))),
                "Coassemble");
        fails(
                new Settings("over-course-page", "courses"),
                List.of(courses(2, 0, false, course(101, ""), course(102, ""), course(103, ""))),
                "Coassemble");
    }

    @Test
    void rejectsATrackingParentMismatchAndInvalidExplicitNativeTrackingIds() throws Exception {
        for (String row :
                List.of(
                        "{\"id\":1,\"courseId\":102,\"identifier\":\"A\"}",
                        "{\"id\":\"not-a-number\"}",
                        "{\"courseId\":\"101\"}",
                        "{\"id\":1,\"courseId\":101,\"error\":{\"status\":404,\"message\":\"private-provider-message\"}}")) {
            fails(
                    new Settings("bad-tracking-" + Math.abs(row.hashCode()), "trackings"),
                    List.of(courses(2, 0, false, course(101, "")), trackings(101, 2, 0, row)),
                    "Coassemble");
        }
    }

    @Test
    void detectsRepeatedParentAndTrackingPagesInsteadOfRunningForever() throws Exception {
        String c = course(101, "");
        fails(
                new Settings("repeat-courses", "courses"),
                List.of(courses(2, 0, false, c), courses(2, 1, false, c)),
                "Coassemble");
        String t = tracking("1", "A", "");
        fails(
                new Settings("repeat-trackings", "trackings"),
                List.of(courses(2, 0, false, c), trackings(101, 2, 0, t), trackings(101, 2, 1, t)),
                "Coassemble");
    }

    @Test
    void enforcesPerCollectionAndWholeScanBudgetsAcrossHiddenParentDiscovery() throws Exception {
        Settings parent = new Settings("parent-budget", "courses");
        parent.pages = 1;
        fails(parent, List.of(courses(2, 0, false, course(101, ""))), "max_pages_per_collection");
        Settings child = new Settings("child-budget", "trackings");
        child.pages = 1;
        fails(
                child,
                List.of(
                        courses(2, 0, false, course(101, "")),
                        trackings(101, 2, 0, tracking("1", "A", ""))),
                "max_pages_per_collection");
        Settings scan = new Settings("scan-budget", "trackings");
        scan.scanPages = 1;
        fails(scan, List.of(courses(2, 0, false, course(101, ""))), "max_pages_per_scan");
    }

    @Test
    void respectsRetryAfterAndUnixEpochResetWhilePacingParentToChildWithTheSameKey()
            throws Exception {
        Settings s = new Settings("retry-after", "courses");
        s.retries = 1;
        program(
                s.name,
                List.of(
                        courses(2, 0, false).put("status", 429).put("Retry-After", "1"),
                        courses(2, 0, false)));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 1000);
        Settings reset = new Settings("epoch-reset", "courses");
        reset.retries = 1;
        program(
                reset.name,
                List.of(
                        courses(2, 0, false).put("status", 429).put("reset_after_seconds", 4),
                        courses(2, 0, false)));
        success(run(reset));
        consumed(reset.name, 2);
        delayAtLeast(reset.name, 3000);
        Settings pace = new Settings("parent-child-pace", "trackings");
        pace.interval = 650;
        program(
                pace.name,
                List.of(
                        courses(2, 0, false, course(101, "")),
                        trackings(101, 2, 0),
                        courses(2, 1, false)));
        success(run(pace));
        consumed(pace.name, 3);
        // Peer arrival follows TLS; this lower bound detects a missing shared pacing gate.
        delayAtLeast(pace.name, 550);
    }

    @Test
    void boundsRetriesAndServerDelaysAndNeverSilentlySkipsRestrictedOrMissingCourses()
            throws Exception {
        Settings s = new Settings("retries", "courses");
        s.retries = 1;
        fails(
                s,
                List.of(
                        courses(2, 0, false).put("status", 503),
                        courses(2, 0, false).put("status", 503)),
                "HTTP 503");
        Settings delay = new Settings("delay-budget", "courses");
        delay.retries = 1;
        delay.retryDelay = 250;
        fails(
                delay,
                List.of(courses(2, 0, false).put("status", 429).put("Retry-After", "3")),
                "max_retry_delay_ms");
        for (int code : new int[] {400, 401, 403, 404}) {
            Settings denied = new Settings("denied-" + code, "courses");
            denied.retries = 3;
            fails(
                    denied,
                    List.of(
                            courses(2, 0, false)
                                    .put("status", code)
                                    .put("response", "private-provider-message")),
                    "HTTP " + code);
        }
        fails(
                new Settings("missing-child", "trackings"),
                List.of(
                        courses(2, 0, false, course(101, "")),
                        trackings(101, 2, 0).put("status", 404)),
                "HTTP 404");
    }

    @Test
    void preservesGzipAndRejectsWireOrDecodedOverflowAndMalformedJsonBeforePublishing()
            throws Exception {
        Settings s = new Settings("gzip", "courses");
        String row = course(101, EXTRA);
        program(
                s.name,
                List.of(courses(2, 0, false, row).put("mode", "gzip"), courses(2, 1, false)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("courses", "101", null, row)));
        for (String mode : List.of("json", "gzip")) {
            Settings small = new Settings("body-" + mode, "courses");
            small.bytes = 256;
            fails(
                    small,
                    List.of(
                            courses(
                                            2,
                                            0,
                                            false,
                                            course(101, ",\"text\":\"" + "x".repeat(2048) + "\""))
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        fails(
                new Settings("encoding", "courses"),
                List.of(courses(2, 0, false).put("encoding", "br")),
                "encoding");
        fails(
                new Settings("bad-json", "courses"),
                List.of(courses(2, 0, false).put("response", "[broken")),
                "JSON");
    }

    @Test
    void validatesResourceSelectionsCompleteNativeAuthorizationAndPageLimitsBeforeHttp()
            throws Exception {
        fails(new Settings("unknown", "unknown"), List.of(), "resources");
        fails(new Settings("duplicate", "courses", "courses"), List.of(), "resources");
        for (String key :
                List.of(
                        " ",
                        "Bearer secret",
                        "Basic secret",
                        "COASSEMBLE::key",
                        "COASSEMBLE:workspace:")) {
            Settings s = new Settings("bad-key-" + Math.abs(key.hashCode()), "courses");
            s.token = key;
            fails(s, List.of(), "token");
        }
        Settings s = new Settings("over-size", "courses");
        s.pageSize = 101;
        fails(s, List.of(), "page_size");
    }

    @Test
    void verifiesCertificateTrustAndHostnameAndRefusesRedirectCredentialForwarding()
            throws Exception {
        Settings ca = new Settings("wrong-ca", "courses");
        ca.trust = wrongTrust;
        fails(ca, List.of(), "certificate");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san", "courses");
            san.trust = wrongNameTrust;
            fails(san, List.of(), "certificate");
        } finally {
            selectIdentity("trusted");
        }
        fails(
                new Settings("redirect", "courses"),
                List.of(courses(2, 0, false).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsContinuousBodyTrafficAndClosesItsSocketAtTheDeadline() throws Exception {
        Settings s = new Settings("deadline", "courses");
        s.request = 2000;
        s.operation = 3000;
        fails(s, List.of(courses(2, 0, false).put("mode", "trickle")), "Coassemble");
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
        Settings s = new Settings("cancel", "courses");
        program(s.name, List.of(courses(2, 0, false).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/coassemble.conf", id, s.variables()));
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
    void restoresAnUnfinishedCoursePageWithoutReopeningTheCommittedInventoryPage()
            throws Exception {
        Settings s = new Settings("course-savepoint", "courses");
        String a = course(101, ""), b = course(102, "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                courses(2, 0, false, a),
                                courses(2, 1, false, b).put("mode", "partial")));
        program("course-restored", List.of(courses(2, 1, false, b), courses(2, 2, false)));
        success(engine.restoreJob("/coassemble.conf", id, s.variables()));
        consumed("course-restored", 2);
        assertRows(
                s.name,
                List.of(expected("courses", "101", null, a), expected("courses", "102", null, b)));
    }

    @Test
    void restoresTrackingPageAfterRevalidatingItsOriginalCourseAndDoesNotReemitTheParent()
            throws Exception {
        Settings s = new Settings("tracking-savepoint");
        String c = course(101, ""), a = tracking("1", "A", ""), b = tracking("2", "B", "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                courses(2, 0, false, c),
                                trackings(101, 2, 0, a),
                                trackings(101, 2, 1, b).put("mode", "partial")));
        program(
                "tracking-restored",
                List.of(
                        courses(2, 0, false, c),
                        trackings(101, 2, 1, b),
                        trackings(101, 2, 2),
                        courses(2, 1, false)));
        success(engine.restoreJob("/coassemble.conf", id, s.variables()));
        consumed("tracking-restored", 4);
        assertRows(
                s.name,
                List.of(
                        expected("courses", "101", null, c),
                        expected("trackings", "1", "101", a),
                        expected("trackings", "2", "101", b)));
    }

    @Test
    void rejectsAChangedRawCourseBeforeIssuingItsRestoredChildRequest() throws Exception {
        Settings s = new Settings("parent-savepoint", "trackings");
        String c = course(101, ""), a = tracking("1", "A", "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                courses(2, 0, false, c),
                                trackings(101, 2, 0, a),
                                trackings(101, 2, 1).put("mode", "partial")));
        program("parent-restored", List.of(courses(2, 0, false, course(101, ",\"changed\":true"))));
        Container.ExecResult result = engine.restoreJob("/coassemble.conf", id, s.variables());
        assertNotEquals(0, result.getExitCode());
        assertTrue((result.getStdout() + result.getStderr()).contains("changed"));
        consumed("parent-restored", 1);
        assertRows(s.name, List.of(expected("trackings", "1", "101", a)));
    }

    @Test
    void restoresATerminalSourceWithoutAuthenticatedTrafficOrDuplicateCommittedRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint", "courses");
        String row = course(101, EXTRA);
        List<JsonNode> wanted = List.of(expected("courses", "101", null, row));
        program(s.name, List.of(courses(2, 0, false, row), courses(2, 1, false)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/coassemble-terminal.conf", id, s.variables()));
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
        consumed(s.name, 2);
        program("terminal-restored", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(
                        () -> engine.restoreJob("/coassemble-terminal.conf", id, s.variables()));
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
    void serializes32Of33TrackingRowsAndRejectsRawParentPrefixOrSuffixChanges() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 1; i <= 33; i++) {
            rows.add(
                    tracking(
                            Integer.toString(i),
                            "learner-" + i,
                            ",\"description\":\"synthetic-response-record\""));
        }
        for (String mode :
                List.of("resume", "changed-prefix", "changed-suffix", "changed-parent")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-prefix")) {
                replay.set(0, replay.get(0).replace("learner-1", "changed"));
            } else if (mode.equals("changed-suffix")) {
                replay.set(32, replay.get(32).replace("learner-33", "changed"));
            }
            String c = course(101, "");
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    courses(50, 0, false, c),
                                    trackings(101, 50, 0, rows.toArray(new String[0])),
                                    courses(
                                            50,
                                            0,
                                            false,
                                            mode.equals("changed-parent")
                                                    ? course(101, ",\"changed\":true")
                                                    : c)));
            if (!mode.equals("changed-parent")) {
                steps.add(trackings(101, 50, 0, replay.toArray(new String[0])));
            }
            if (mode.equals("resume")) {
                steps.add(trackings(101, 50, 1));
                steps.add(courses(50, 1, false));
            }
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
                tasks.submit(() -> engine.executeJob("/coassemble.conf", id, s.variables()));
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

    private static String course(long id, String extra) {
        return "{\"id\":" + id + ",\"name\":\"Course " + id + "\"" + extra + "}";
    }

    private static String tracking(String id, String learner, String extra) {
        return "{"
                + (id == null ? "" : "\"id\":" + id + ",")
                + "\"identifier\":\""
                + learner
                + "\",\"clientIdentifier\":null"
                + extra
                + "}";
    }

    private static ObjectNode get(String path, String query, String... rows) {
        return JSON.createObjectNode()
                .put("path", BASE + path)
                .put("query", query)
                .put("response", "[" + String.join(",", rows) + "]");
    }

    private static ObjectNode courses(int length, int page, boolean deleted, String... rows) {
        return get("courses", "length=" + length + "&page=" + page + "&deleted=" + deleted, rows);
    }

    private static ObjectNode trackings(long course, int length, int page, String... rows) {
        return get("trackings", "id=" + course + "&length=" + length + "&page=" + page, rows);
    }

    private static JsonNode expected(String resource, String id, String course, String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("id", id)
                        .put("course_id", course);
        row.set("record", JSON.readTree(payload));
        return row;
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 4, line);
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
        return engine.executeJob("/coassemble.conf", jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(CoassemblePeer.TOKEN), "data API key leaked");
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
                                CoassemblePeer.PASSWORD,
                                "-keypass",
                                CoassemblePeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CoassemblePeer.PASSWORD.toCharArray());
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
     * Synthetic job settings with explicit paging and transport limits.
     *
     * <p>Each invocation passes a fresh argument array to the real engine container.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String trust = CoassembleIT.trust;
        String token = CoassemblePeer.TOKEN;
        int request = 60000;
        int operation = 70000;
        int retries;
        int interval;
        int retryDelay = 60000;
        int bytes = 8388608;
        int pages = 10000;
        int scanPages = 100000;
        boolean deleted;
        int pageSize = 2;

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            ArrayNode selection = JSON.createArrayNode();
            for (String resource : resources) {
                selection.add(resource);
            }
            List<String> values =
                    new ArrayList<>(
                            List.of(
                                    "api.output=" + name,
                                    "api.resources=" + selection,
                                    "api.token=" + token,
                                    "api.certificate=" + trust,
                                    "api.request_timeout=" + request,
                                    "api.operation_timeout=" + operation,
                                    "api.retries=" + retries,
                                    "api.retry_delay=" + retryDelay,
                                    "api.bytes=" + bytes,
                                    "api.pages=" + pages,
                                    "api.scan_pages=" + scanPages,
                                    "api.deleted=" + deleted,
                                    "api.interval=" + interval,
                                    "api.page_size=" + pageSize));
            return values.toArray(new String[0]);
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/coassemble-peer";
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
            container.withExtraHost(CoassemblePeer.HOST, "127.0.0.1");
            container.withExtraHost("coassemble-trap.invalid", "127.0.0.1");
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
                stage(container, CoassemblePeer.class);
                stage(container, CoassembleRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Coassemble fixture", failure);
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
                    CoassemblePeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/coassemble.conf",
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
                    CoassembleRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/coassemble-" + name;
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
