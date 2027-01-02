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
package org.apache.seatunnel.e2e.connector.customerly;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.customerly.CustomerlyRecoveryProbe;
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
 * Verifies native Customerly API reads through Java 11 Zeta.
 *
 * <p>Independent literal HTTPS fixtures validate each route, Bearer authorization, scope and
 * continuation before committed full rows are compared as a multiset. No production resource table
 * is used to build fixtures.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CustomerlyIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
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
        trust = identity("trusted", CustomerlyPeer.HOST, "");
        wrongTrust = identity("untrusted", CustomerlyPeer.HOST, "");
        wrongNameTrust = identity("wrong-name", "unrelated.invalid", "");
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

    private static final String LIST = "/v2/contacts";
    private static final String EARLIER = "2024-02-29 12:34:55";
    private static final String BOUNDARY = "2024-02-29 12:34:56";
    private static final String LATER = "2024-02-29 12:34:57";
    private static final String LARGE = "9223372036854775808";

    @Test
    void listsBothRolesAndHydratesPreciseNativeRecords() throws Exception {
        Settings settings = new Settings("both-roles", "leads", "users");
        settings.pageSize = 1;
        String lead = profile("9", "lead", EARLIER);
        String user = profile(LARGE, "user", LATER);
        program(
                settings.name,
                List.of(
                        list("lead", 1, null, null, summary("9", "lead")),
                        detail("9", lead),
                        list("user", 1, null, null, summary(LARGE, "user")),
                        detail(LARGE, user)));
        success(run(settings));
        consumed(settings.name, 4);
        assertRows(
                settings.name,
                List.of(
                        expected("leads", "9", EARLIER, lead),
                        expected("users", LARGE, LATER, user)));
    }

    @Test
    void followsExplicitOffsetsAfterShortAndEmptyNonterminalPages() throws Exception {
        Settings settings = new Settings("short-empty-offsets", "leads");
        settings.pageSize = 3;
        String first = profile("20", "lead", BOUNDARY);
        String last = profile("30", "lead", LATER);
        program(
                settings.name,
                List.of(
                        list("lead", 3, null, 4L, summary("20", "lead")),
                        detail("20", first),
                        list("lead", 3, 4L, 7L),
                        list("lead", 3, 7L, null, summary("30", "lead")),
                        detail("30", last)));
        success(run(settings));
        consumed(settings.name, 5);
        assertRows(
                settings.name,
                List.of(
                        expected("leads", "20", BOUNDARY, first),
                        expected("leads", "30", LATER, last)));
    }

    @Test
    void emitsNoRowsAndNoExtraListRequestsForTwoEmptyRoles() throws Exception {
        Settings settings = new Settings("empty-roles", "users", "leads");
        program(settings.name, List.of(list("user", 50, null, null), list("lead", 50, null, null)));
        success(run(settings));
        consumed(settings.name, 2);
        assertRows(settings.name, List.of());
    }

    @Test
    void appliesAnInclusiveNativeDateAndHydratesEvenFilteredRows() throws Exception {
        Settings settings = new Settings("native-boundary", "users");
        settings.config = "/customerly-dated.conf";
        String older = profile("1", "user", EARLIER);
        String equal = profile("2", "user", BOUNDARY);
        String later = profile("3", "user", LATER);
        String nullDate = profile("4", "user", null);
        String absentDate = profile("5", "user", null).replace(",\"last_update\":null", "");
        program(
                settings.name,
                List.of(
                        list(
                                "user",
                                50,
                                null,
                                3L,
                                summary("1", "user"),
                                summary("2", "user"),
                                summary("3", "user")),
                        detail("1", older),
                        detail("2", equal),
                        detail("3", later),
                        list("user", 50, 3L, null, summary("4", "user"), summary("5", "user")),
                        detail("4", nullDate),
                        detail("5", absentDate)));
        success(run(settings));
        consumed(settings.name, 7);
        assertRows(
                settings.name,
                List.of(
                        expected("users", "2", BOUNDARY, equal),
                        expected("users", "3", LATER, later),
                        expected("users", "4", null, nullDate),
                        expected("users", "5", null, absentDate)));
    }

    @Test
    void rejectsMissingMalformedAndNonAdvancingNativeCursors() throws Exception {
        for (String cursor :
                List.of(
                        "",
                        ",\"cursor\":\"1\"",
                        ",\"cursor\":0",
                        ",\"cursor\":-1",
                        ",\"cursor\":1.1",
                        ",\"cursor\":9223372036854775808")) {
            Settings settings =
                    new Settings("cursor-invalid-" + Math.abs(cursor.hashCode()), "leads");
            fails(
                    settings,
                    List.of(
                            list("lead", 50, null, null)
                                    .put("response", "{\"contacts\":[]" + cursor + "}")),
                    "invalid contacts page or non-advancing cursor");
        }
        Settings repeated = new Settings("cursor-repeated", "users");
        fails(
                repeated,
                List.of(list("user", 50, null, 3L), list("user", 50, 3L, 3L)),
                "non-advancing cursor");
    }

    @Test
    void rejectsWrongRoleDuplicateAndOverlappingPageIdentities() throws Exception {
        for (String id : List.of("0", "-1", "1.1", "\"1\"")) {
            Settings settings = new Settings("bad-contact-id-" + Math.abs(id.hashCode()), "leads");
            fails(
                    settings,
                    List.of(list("lead", 50, null, null, summary(id, "lead"))),
                    "invalid contact ID or role");
        }
        fails(
                new Settings("wrong-summary-role", "leads"),
                List.of(list("lead", 50, null, null, summary("1", "user"))),
                "invalid contact ID or role");
        fails(
                new Settings("duplicate-summary", "leads"),
                List.of(list("lead", 50, null, null, summary("1", "lead"), summary("1", "lead"))),
                "duplicated or out of ascending order");
        Settings overlap = new Settings("overlapping-summary", "users");
        fails(
                overlap,
                List.of(
                        list("user", 50, null, 1L, summary("12", "user")),
                        detail("12", profile("12", "user", BOUNDARY)),
                        list("user", 50, 1L, null, summary("11", "user"))),
                "duplicated or out of ascending order");
    }

    @Test
    void rejectsDetailsForOtherIdentitiesAndInvalidDates() throws Exception {
        for (String wrong :
                List.of(
                        profile("2", "lead", BOUNDARY),
                        profile("1", "user", BOUNDARY),
                        profile("1", "lead", "2025-02-29 12:34:56"),
                        profile("1", "lead", "2024-02-29T12:34:56Z"),
                        profile("1", "lead", BOUNDARY).replace(quote(BOUNDARY), "1709210096"))) {
            Settings settings = new Settings("wrong-detail-" + Math.abs(wrong.hashCode()), "leads");
            String reason =
                    wrong.contains("\"contact_id\":2")
                            ? "does not match the listed contact ID"
                            : wrong.contains("\"role\":\"user\"")
                                    ? "invalid contact ID or role"
                                    : "invalid last_update";
            fails(
                    settings,
                    List.of(list("lead", 50, null, null, summary("1", "lead")), detail("1", wrong)),
                    reason);
            assertRows(settings.name, List.of());
        }
    }

    @Test
    void failsOnDeniedOrDisappearingContactWithoutRetryingOrLeakingPayload() throws Exception {
        for (int status : List.of(401, 403, 404)) {
            Settings settings = new Settings("detail-status-" + status, "users");
            settings.attempts = 3;
            fails(
                    settings,
                    List.of(
                            list("user", 50, null, null, summary("1", "user")),
                            detail(
                                            "1",
                                            "{\"error\":{\"message\":\"private-provider-message "
                                                    + CustomerlyPeer.TOKEN
                                                    + "\"}}")
                                    .put("status", status)),
                    "HTTP " + status);
            assertRows(settings.name, List.of());
        }
        fails(
                new Settings("error-envelope", "users"),
                List.of(
                        list("user", 50, null, null)
                                .put(
                                        "response",
                                        "{\"error\":{\"message\":\"private-provider-message\"}}")),
                "provider returned an error envelope");
    }

    @Test
    void retriesSafeDetailWithProviderWaitAndExplicitAttemptLimits() throws Exception {
        Settings settings = new Settings("retry-detail", "users");
        settings.attempts = 3;
        String restored = profile("1", "user", BOUNDARY);
        program(
                settings.name,
                List.of(
                        list("user", 50, null, null, summary("1", "user")),
                        detail("1", "").put("status", 429).put("Retry-After", "2"),
                        detail("1", "").put("status", 503).put("Retry-After", "0"),
                        detail("1", restored)));
        success(run(settings));
        consumed(settings.name, 4);
        List<String> times = engine.lines(settings.name + ".times");
        assertTrue(
                Long.parseLong(times.get(2)) - Long.parseLong(times.get(1)) >= 2000L,
                times.toString());
        assertRows(settings.name, List.of(expected("users", "1", BOUNDARY, restored)));

        Settings zero = new Settings("retry-zero-no-implicit", "users");
        fails(
                zero,
                List.of(list("user", 50, null, null).put("status", 503).put("Retry-After", "0")),
                "HTTP 503 retry budget exhausted");
        Settings excessive = new Settings("retry-beyond-timeout", "users");
        excessive.attempts = 2;
        fails(
                excessive,
                List.of(list("user", 50, null, null).put("status", 429).put("Retry-After", "601")),
                "retry delay exceeds request deadline");
    }

    @Test
    void boundsLogicalListAndDetailRequestsAndPageSize() throws Exception {
        Settings exact = new Settings("exact-request-cap", "users");
        exact.requests = 2;
        String item = profile("1", "user", BOUNDARY);
        program(
                exact.name,
                List.of(list("user", 50, null, null, summary("1", "user")), detail("1", item)));
        success(run(exact));
        consumed(exact.name, 2);
        assertRows(exact.name, List.of(expected("users", "1", BOUNDARY, item)));
        Settings blocked = new Settings("detail-over-budget", "users");
        blocked.requests = 1;
        fails(
                blocked,
                List.of(list("user", 50, null, null, summary("1", "user"))),
                "max_requests exhausted");
        Settings over = new Settings("oversized-list", "users");
        over.pageSize = 1;
        fails(
                over,
                List.of(list("user", 1, null, null, summary("1", "user"), summary("2", "user"))),
                "invalid contacts page");
    }

    @Test
    void verifiesCustomCertificateHostAndNeverFollowsRedirects() throws Exception {
        Settings wrongCa = new Settings("wrong-ca", "users");
        wrongCa.certificate = wrongTrust;
        fails(wrongCa, List.of(), "TLS certificate");
        selectIdentity("wrong-name");
        Settings wrongHost = new Settings("wrong-san", "users");
        wrongHost.certificate = wrongNameTrust;
        fails(wrongHost, List.of(), "TLS certificate");
        selectIdentity("trusted");
        fails(
                new Settings("cross-origin", "users"),
                List.of(list("user", 50, null, null).put("status", 307).put("mode", "redirect")),
                "HTTP 307");
    }

    @Test
    void acceptsNegotiatedGzipAndBoundsDecodedDetailBytes() throws Exception {
        Settings valid = new Settings("two-gzip-reads", "leads");
        String item = profile("1", "lead", null);
        program(
                valid.name,
                List.of(
                        list("lead", 50, null, null, summary("1", "lead")).put("mode", "gzip"),
                        detail("1", item).put("mode", "gzip")));
        success(run(valid));
        consumed(valid.name, 2);
        assertRows(valid.name, List.of(expected("leads", "1", null, item)));
        Settings cap = new Settings("decoded-detail-limit", "leads");
        cap.bytes = 1024;
        String large = item.replace("\"attr\"", quote("x".repeat(2048)));
        fails(
                cap,
                List.of(
                        list("lead", 50, null, null, summary("1", "lead")),
                        detail("1", large).put("mode", "gzip")),
                "max_response_bytes");
        fails(
                new Settings("unsupported-encoding", "leads"),
                List.of(list("lead", 50, null, null).put("encoding", "br")),
                "unsupported response compression");
    }

    @Test
    void failsClosedOnInvalidJsonEncodingAndContentType() throws Exception {
        fails(
                new Settings("non-json", "users"),
                List.of(list("user", 50, null, null).put("mime", "text/plain")),
                "Content-Type");
        fails(
                new Settings("utf8-invalid", "users"),
                List.of(
                        list("user", 50, null, null)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "invalid UTF-8 JSON");
        for (String invalid :
                List.of(
                        "{\"contacts\":[],\"contacts\":[],\"cursor\":null}",
                        "{\"contacts\":[],\"cursor\":null} false")) {
            fails(
                    new Settings("invalid-json-" + Math.abs(invalid.hashCode()), "users"),
                    List.of(list("user", 50, null, null).put("response", invalid)),
                    "invalid UTF-8 JSON");
        }
    }

    @Test
    void validatesReadScopeOptionsBeforeOpeningANetworkConnection() throws Exception {
        Settings duplicate = new Settings("bad-scope", "users", "users");
        fails(duplicate, List.of(), "duplicate resource");
        Settings wrongDate = new Settings("bad-date-option", "users");
        wrongDate.config = "/customerly-dated.conf";
        wrongDate.start = "2025-02-29 12:34:56";
        fails(wrongDate, List.of(), "valid yyyy-MM-dd HH:mm:ss");
        Settings endpoint = new Settings("bad-endpoint", "users");
        endpoint.endpoint = "https://" + CustomerlyPeer.HOST + "/v2/contacts";
        fails(endpoint, List.of(), "HTTPS origin without path");
        Settings split = new Settings("bad-parallelism", "users");
        split.parallelism = 2;
        fails(split, List.of(), "parallelism 1");
    }

    @Test
    void enforcesTheDeadlineDuringAStreamingDetailResponse() throws Exception {
        Settings settings = new Settings("detail-deadline", "users");
        settings.timeout = 2500;
        fails(
                settings,
                List.of(
                        list("user", 50, null, null, summary("1", "user")),
                        detail("1", profile("1", "user", BOUNDARY)).put("mode", "trickle")),
                "deadline");
        Awaitility.await()
                .atMost(8, TimeUnit.SECONDS)
                .until(() -> engine.exists(settings.name + ".disconnect"));
        assertRows(settings.name, List.of());
    }

    @Test
    void cancelsAnUnfinishedDetailWithoutPublishingAPartialContact() throws Exception {
        Settings settings = new Settings("cancel-detail", "users");
        program(
                settings.name,
                List.of(
                        list("user", 50, null, null, summary("1", "user")),
                        detail("1", profile("1", "user", BOUNDARY)).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(settings.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(8, TimeUnit.SECONDS)
                    .until(() -> engine.exists(settings.name + ".disconnect"));
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(settings.name, 2);
        assertRows(settings.name, List.of());
    }

    @Test
    void restoresInsideAListPageWithoutRehydratingTheCommittedPrefix() throws Exception {
        Settings settings = new Settings("within-page-savepoint", "users");
        String first = profile("1", "user", BOUNDARY), second = profile("2", "user", LATER);
        ObjectNode page = list("user", 50, null, null, summary("1", "user"), summary("2", "user"));
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                page,
                                detail("1", first),
                                detail("2", second).put("mode", "partial")));
        String replay = "within-page-replay";
        program(replay, List.of(page, detail("2", second)));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(replay, 2);
        assertRows(
                settings.name,
                List.of(
                        expected("users", "1", BOUNDARY, first),
                        expected("users", "2", LATER, second)));
    }

    @Test
    void restoresAtAProviderOffsetAndDoesNotRequeryTheCompletedPage() throws Exception {
        Settings settings = new Settings("offset-savepoint", "leads");
        settings.pageSize = 1;
        String first = profile("1", "lead", BOUNDARY), second = profile("2", "lead", LATER);
        ObjectNode next = list("lead", 1, 7L, null, summary("2", "lead"));
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                list("lead", 1, null, 7L, summary("1", "lead")),
                                detail("1", first),
                                next.deepCopy().put("mode", "partial")));
        String replay = "offset-replay";
        program(replay, List.of(next, detail("2", second)));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(replay, 2);
        assertRows(
                settings.name,
                List.of(
                        expected("leads", "1", BOUNDARY, first),
                        expected("leads", "2", LATER, second)));
    }

    @Test
    void rejectsAChangedSavedWorklistBeforeFetchingAnySuffixDetail() throws Exception {
        Settings settings = new Settings("drift-savepoint", "users");
        String committed = profile("1", "user", BOUNDARY);
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                list(
                                        "user",
                                        50,
                                        null,
                                        null,
                                        summary("1", "user"),
                                        summary("2", "user")),
                                detail("1", committed),
                                detail("2", profile("2", "user", LATER)).put("mode", "partial")));
        String replay = "drift-replay";
        program(
                replay,
                List.of(list("user", 50, null, null, summary("1", "user"), summary("3", "user"))));
        failed(
                engine.restoreJob(settings.config, id, settings.variables()),
                "replayed contacts page has changed");
        consumed(replay, 1);
        assertRows(settings.name, List.of(expected("users", "1", BOUNDARY, committed)));
    }

    @Test
    void restoresTerminalRoleTraversalWithoutNetworkOrDuplicatedRows() throws Exception {
        Settings settings = new Settings("terminal-savepoint", "leads");
        settings.config = "/customerly-terminal.conf";
        String item = profile("1", "lead", BOUNDARY);
        List<JsonNode> wanted = List.of(expected("leads", "1", BOUNDARY, item));
        program(
                settings.name,
                List.of(list("lead", 50, null, null, summary("1", "lead")), detail("1", item)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(settings.name, wanted));
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(settings.name, 2);
        String replay = "terminal-replay";
        program(replay, List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed(replay, 0);
            assertRows(settings.name, wanted);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void packagedReaderRestoresTheThirtyThirdDetailAndChecksZeroWorkLifecycle() throws Exception {
        List<String> summaries = new ArrayList<>();
        List<ObjectNode> prefix = new ArrayList<>();
        for (int id = 1; id <= 33; id++) {
            summaries.add(summary(Integer.toString(id), "user"));
            if (id <= 32) {
                prefix.add(
                        detail(
                                Integer.toString(id),
                                profile(Integer.toString(id), "user", BOUNDARY)));
            }
        }
        for (String mode : List.of("resume", "reordered", "changed")) {
            List<String> replay = new ArrayList<>(summaries);
            if (mode.equals("changed")) {
                replay.set(0, replay.get(0).replace("\"name\":null", "\"name\":\"changed\""));
            } else if (mode.equals("reordered")) {
                ObjectNode reordered = (ObjectNode) JSON.readTree(replay.get(0));
                JsonNode id = reordered.remove("contact_id");
                reordered.set("contact_id", id);
                replay.set(0, reordered.toString());
            }
            List<ObjectNode> script = new ArrayList<>();
            script.add(list("user", 50, null, null, summaries.toArray(new String[0])));
            script.addAll(prefix);
            script.add(list("user", 50, null, null, replay.toArray(new String[0])));
            if (!mode.equals("changed")) {
                script.add(detail("33", profile("33", "user", LATER)));
            }
            String name = "probe-" + mode;
            program(name, script);
            success(engine.probe(mode));
            consumed(name, script.size());
        }
        program("probe-lifecycle", List.of());
        success(engine.probe("zero"));
        consumed("probe-lifecycle", 0);
    }

    private static String quote(String value) {
        return JSON.getNodeFactory().textNode(value).toString();
    }

    private static String summary(String id, String role) {
        return "{\"contact_id\":" + id + ",\"role\":" + quote(role) + ",\"name\":null}";
    }

    private static String profile(String id, String role, String update) {
        return "{\"contact_id\":"
                + id
                + ",\"role\":"
                + quote(role)
                + ",\"last_update\":"
                + (update == null ? "null" : quote(update))
                + ",\"bounce\":false,\"unsubscribe\":false,\"email_tracking_opt_out\":false,\"spam\":false"
                + ",\"is_name_autogenerated\":false,\"was_lead\":false,\"email\":null,\"tags\":[\"客户\"]"
                + ",\"attributes\":{\"attr\":\"test\"}"
                + EXTRA
                + "}";
    }

    private static ObjectNode list(String role, int size, Long after, Long next, String... items) {
        String query =
                "role="
                        + role
                        + "&order=ascending&per_page="
                        + size
                        + (after == null ? "" : "&cursor=" + after);
        return JSON.createObjectNode()
                .put("path", LIST)
                .put("query", query)
                .put(
                        "response",
                        "{\"contacts\":[" + String.join(",", items) + "],\"cursor\":" + next + "}");
    }

    private static ObjectNode detail(String id, String json) {
        return JSON.createObjectNode().put("path", LIST + "/" + id).put("response", json);
    }

    private static JsonNode expected(String resource, String id, String update, String raw)
            throws Exception {
        ObjectNode row = JSON.createObjectNode().put("resource", resource).put("contact_id", id);
        row.put("last_update", update);
        row.set("payload", JSON.readTree(raw));
        return row;
    }

    private String saveBlocked(Settings settings, List<ObjectNode> steps) throws Exception {
        program(settings.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(settings.name + ".started"));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            engine.touch(settings.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(settings.name, steps.size());
        return id;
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
        return engine.executeJob(settings.config, jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        failed(run(settings), reason);
        consumed(settings.name, steps.size());
    }

    private static void failed(Container.ExecResult result, String reason) {
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(CustomerlyPeer.TOKEN), "authorization token leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
    }

    private static String jobId() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static String identity(String name, String hostname, String additionalSan)
            throws Exception {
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
                                "SAN=dns:" + hostname + additionalSan,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                CustomerlyPeer.PASSWORD,
                                "-keypass",
                                CustomerlyPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CustomerlyPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/customerly-peer/" + name + ".pem";
    }

    /**
     * Configures one job's resource selection, authorization and read limits.
     *
     * <p>A separate TLS origin is owned by the test container.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String certificate = trust;
        String endpoint = "https://" + CustomerlyPeer.HOST;
        String config = "/customerly.conf";
        String start = "2024-02-29 12:34:56";
        int pageSize = 50;
        int requests = 10000;
        int attempts = 1;
        int timeout = 60000;
        int bytes = 8388608;
        int interval;
        int parallelism = 1;

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.resources=" + JSON.valueToTree(resources),
                "api.endpoint=" + endpoint,
                "api.token=" + CustomerlyPeer.TOKEN,
                "api.certificate=" + certificate,
                "api.start=" + start,
                "api.parallelism=" + parallelism,
                "api.page_size=" + pageSize,
                "api.requests=" + requests,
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
        private static final String PEER = "/tmp/customerly-peer";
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
         * <p>The synthetic API hostname resolves to loopback only inside this container.
         */
        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            container.withExtraHost(CustomerlyPeer.HOST, "127.0.0.1");
            container.withExtraHost("customerly-trap.invalid", "127.0.0.1");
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
                stage(container, CustomerlyPeer.class);
                stage(container, CustomerlyRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Customerly fixture", failure);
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
                    CustomerlyPeer.class.getName(),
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
                    CustomerlyRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/customerly-" + name;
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
