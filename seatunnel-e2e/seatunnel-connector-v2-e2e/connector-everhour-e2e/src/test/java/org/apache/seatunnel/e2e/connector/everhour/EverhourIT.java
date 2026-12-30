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
package org.apache.seatunnel.e2e.connector.everhour;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.everhour.EverhourRecoveryProbe;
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
 * Verifies native project discovery, inclusive dates and page recovery through real Zeta jobs.
 *
 * <p>Independent TLS fixtures assert bare arrays and endpoint-specific paging without a live
 * account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EverhourIT extends TestSuiteBase {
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
        trust = identity("trusted", EverhourPeer.HOST);
        wrongTrust = identity("untrusted", EverhourPeer.HOST);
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

    private static final String EXTRA =
            ",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"";

    private static final String FIRST = "2024-02-28", LAST = "2024-03-01";

    @Test
    void readsSixNativeFamiliesWithExplicitTimeBoundsAndCompleteProviderRecords() throws Exception {
        Settings s = new Settings("all-six");
        s.resources = null;
        String project = text("as:1", EXTRA),
                task =
                        text(
                                "ev:task",
                                ",\"projects\":[\"as:1\"],\"completed\":true,\"labels\":[\"done\"]"),
                time =
                        numeric(
                                "9007199254740993",
                                ",\"date\":\"2024-02-29\",\"time\":0,\"task\":{\"id\":\"ev:task\",\"projects\":[\"as:1\"]},\"history\":[null]"
                                        + EXTRA),
                client =
                        numeric(
                                "2",
                                ",\"projects\":[\"as:1\"],\"budget\":{\"budget\":123456789012345678.12345678900}"),
                user = numeric("3", ",\"permissions\":[],\"createdAt\":\"2024-02-29 00:00:00\"");
        program(
                s.name,
                List.of(
                        page("projects", null, 1, 100, project),
                        page("tasks", "as:1", 1, 100, task),
                        page("time_records", "as:1", 1, 100, time),
                        array("clients", null, client),
                        page("time", null, 1, 100, time),
                        array("users", null, user)));
        success(run(s));
        consumed(s.name, 6);
        assertRows(
                s.name,
                List.of(
                        expected("projects", "as:1", "as:1", project),
                        expected("tasks", "as:1", "ev:task", task),
                        expected("time_records", "as:1", "9007199254740993", time),
                        expected("clients", null, "2", client),
                        expected("time", null, "9007199254740993", time),
                        expected("users", null, "3", user)));
    }

    @Test
    void discoversHiddenProjectsOnceAndEncodesNativeIdsAsSinglePathSegments() throws Exception {
        Settings s = new Settings("hidden-encoded-project");
        s.resources = "tasks";
        String project = text("as:100 +?#", ""),
                task = text("same", ",\"projects\":[\"as:100 +?#\"]");
        program(
                s.name,
                List.of(
                        page("projects", null, 1, 100, project, project),
                        page("tasks", "as:100 +?#", 1, 100, task)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("tasks", "as:100 +?#", "same", task)));
        Settings unicode = new Settings("unicode-project");
        unicode.resources = "tasks";
        String nativeProject = text("项目:1", ""), nativeTask = text("t1", "");
        program(
                unicode.name,
                List.of(
                        page("projects", null, 1, 100, nativeProject),
                        page("tasks", "项目:1", 1, 100, nativeTask)));
        success(run(unicode));
        consumed(unicode.name, 2);
        assertRows(unicode.name, List.of(expected("tasks", "项目:1", "t1", nativeTask)));
        Settings overlap = new Settings("cross-project-task");
        overlap.resources = "tasks";
        String shared = text("same", ",\"projects\":[\"as:1\",\"ev:2\"]");
        program(
                overlap.name,
                List.of(
                        page("projects", null, 1, 100, text("as:1", ""), text("ev:2", "")),
                        page("tasks", "as:1", 1, 100, shared),
                        page("tasks", "ev:2", 1, 100, shared)));
        success(run(overlap));
        consumed(overlap.name, 3);
        assertRows(
                overlap.name,
                List.of(
                        expected("tasks", "as:1", "same", shared),
                        expected("tasks", "ev:2", "same", shared)));
        Settings visible = new Settings("duplicate-project-output");
        visible.resources = "projects";
        String repeated = text("p1", "");
        program(visible.name, List.of(page("projects", null, 1, 100, repeated, repeated)));
        success(run(visible));
        consumed(visible.name, 1);
        assertRows(
                visible.name,
                List.of(
                        expected("projects", "p1", "p1", repeated),
                        expected("projects", "p1", "p1", repeated)));
        Settings empty = new Settings("no-projects");
        empty.resources = "tasks,time_records";
        program(empty.name, List.of(page("projects", null, 1, 100)));
        success(run(empty));
        consumed(empty.name, 1);
        assertRows(empty.name, List.of());
    }

    @Test
    void followsOneBasedPagesAndDoesNotInventPagingForFullClientOrUserDirectories()
            throws Exception {
        Settings s = new Settings("project-pages");
        s.resources = "projects";
        s.page = 1;
        String a = text("p1", ""), b = text("p2", "");
        program(
                s.name,
                List.of(
                        page("projects", null, 1, 1, a),
                        page("projects", null, 2, 1, b),
                        page("projects", null, 3, 1)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(expected("projects", "p1", "p1", a), expected("projects", "p2", "p2", b)));
        for (String resource : List.of("clients", "users")) {
            Settings full = new Settings("full-" + resource);
            full.resources = resource;
            full.page = 1;
            full.start = null;
            full.end = null;
            List<String> rows = new ArrayList<>();
            List<JsonNode> wanted = new ArrayList<>();
            for (int i = 1; i <= 64; i++) {
                String raw = numeric(Integer.toString(i), EXTRA);
                rows.add(raw);
                wanted.add(expected(resource, null, Integer.toString(i), raw));
            }
            program(full.name, List.of(array(resource, null, rows.toArray(new String[0]))));
            success(run(full));
            consumed(full.name, 1);
            assertRows(full.name, wanted);
        }
    }

    @Test
    void treatsDateBoundsAsInclusiveAndRequiresThemInsteadOfSilentlyReadingOnlyToday()
            throws Exception {
        Settings s = new Settings("inclusive-dates");
        s.resources = "time";
        String first = timed("1", FIRST), leap = timed("2", "2024-02-29"), last = timed("3", LAST);
        program(s.name, List.of(page("time", null, 1, 100, first, leap, last)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name,
                List.of(
                        expected("time", null, "1", first),
                        expected("time", null, "2", leap),
                        expected("time", null, "3", last)));
        Settings same = new Settings("same-day");
        same.resources = "time";
        same.start = "2024-02-29";
        same.end = "2024-02-29";
        ObjectNode one = page("time", null, 1, 100, leap);
        ((ObjectNode) one.path("query")).put("from", same.start).put("to", same.end);
        program(same.name, List.of(one));
        success(run(same));
        consumed(same.name, 1);
        assertRows(same.name, List.of(expected("time", null, "2", leap)));
        Settings missing = new Settings("missing-time-bounds");
        missing.resources = "time";
        missing.start = null;
        missing.end = null;
        fails(missing, List.of(), "start_date and end_date");
        Settings pair = new Settings("unpaired-bounds");
        pair.start = null;
        fails(pair, List.of(), "start_date and end_date");
        Settings reverse = new Settings("reversed-bounds");
        reverse.end = "2024-02-27";
        fails(reverse, List.of(), "end_date");
        int i = 0;
        for (String value : List.of("2024-02-30", "2024-02-29T00:00:00Z", "2024-2-29")) {
            Settings bad = new Settings("bad-bound-" + i++);
            bad.start = value;
            fails(bad, List.of(), "start_date");
        }
        for (String value : List.of("2024-02-27", "2024-03-02", "2024-02-30")) {
            Settings bad = new Settings("bad-record-date-" + i++);
            bad.resources = "time";
            fails(bad, List.of(page("time", null, 1, 100, first, timed("4", value))), "date");
        }
        for (String raw :
                List.of(
                        "{\"id\":4}",
                        "{\"id\":4,\"date\":null}",
                        "{\"id\":4,\"date\":4}",
                        "{\"id\":4,\"date\":\"2024-02-29T00:00:00Z\"}")) {
            Settings bad = new Settings("date-field-" + i++);
            bad.resources = "time";
            fails(bad, List.of(page("time", null, 1, 100, first, raw)), "date");
        }
    }

    @Test
    void enforcesPageRowsAndDiscoveryLimitsBeforePublishingTheirValidPrefix() throws Exception {
        Settings pages = new Settings("page-budget");
        pages.resources = "projects";
        pages.page = 1;
        pages.pages = 1;
        fails(
                pages,
                List.of(page("projects", null, 1, 1, text("p1", ""))),
                "max_pages_per_resource");
        Settings exact = new Settings("page-exact");
        exact.resources = "projects";
        exact.page = 2;
        exact.pages = 1;
        String project = text("p1", "");
        program(exact.name, List.of(page("projects", null, 1, 2, project)));
        success(run(exact));
        consumed(exact.name, 1);
        assertRows(exact.name, List.of(expected("projects", "p1", "p1", project)));
        Settings rows = new Settings("row-over");
        rows.maxRows = 1;
        fails(
                rows,
                List.of(array("clients", null, numeric("1", ""), numeric("2", ""))),
                "row or page limit");
        Settings server = new Settings("page-over");
        server.resources = "projects";
        server.page = 1;
        fails(
                server,
                List.of(page("projects", null, 1, 1, project, text("p2", ""))),
                "row or page limit");
        Settings discovery = new Settings("project-over");
        discovery.resources = "tasks";
        discovery.projects = 1;
        fails(
                discovery,
                List.of(page("projects", null, 1, 100, project, text("p2", ""))),
                "max_projects");
        Settings bound = new Settings("project-exact");
        bound.resources = "tasks";
        bound.projects = 1;
        String task = text("t1", "");
        program(
                bound.name,
                List.of(
                        page("projects", null, 1, 100, project),
                        page("tasks", "p1", 1, 100, task)));
        success(run(bound));
        consumed(bound.name, 2);
        assertRows(bound.name, List.of(expected("tasks", "p1", "t1", task)));
        int i = 0;
        for (String id : List.of("1e129", "1e1000000000", "1e-129"))
            fails(
                    new Settings("numeric-limit-" + i++),
                    List.of(
                            array("clients", null)
                                    .put("response", "[{\"id\":1},{\"id\":" + id + "}]")),
                    "Everhour");
    }

    @Test
    void rejectsMalformedArraysIdsUnsafeParentsAndChangedOwnershipBeforeAnyPageOutput()
            throws Exception {
        int i = 0;
        for (String root : List.of("{}", "null", "{\"error\":\"private-provider-message\"}"))
            fails(
                    new Settings("bad-root-" + i++),
                    List.of(array("clients", null).put("response", root)),
                    "collection array");
        for (String raw : List.of("{}", "{\"id\":null}", "{\"id\":\"1\"}", "[]"))
            fails(
                    new Settings("bad-number-" + i++),
                    List.of(array("clients", null, numeric("1", ""), raw)),
                    "Everhour");
        for (String id : List.of(".", "..", "path/escape", "path\\escape", " ")) {
            Settings s = new Settings("unsafe-project-" + i++);
            s.resources = "tasks";
            fails(
                    s,
                    List.of(page("projects", null, 1, 100, text("p1", ""), text(id, ""))),
                    "project id");
        }
        Settings task = new Settings("wrong-task-owner");
        task.resources = "tasks";
        fails(
                task,
                List.of(
                        page("projects", null, 1, 100, text("p1", "")),
                        page("tasks", "p1", 1, 100, text("t1", ",\"projects\":[\"p2\"]"))),
                "ownership");
        Settings time = new Settings("wrong-time-owner");
        time.resources = "time_records";
        fails(
                time,
                List.of(
                        page("projects", null, 1, 100, text("p1", "")),
                        page(
                                "time_records",
                                "p1",
                                1,
                                100,
                                numeric(
                                        "1",
                                        ",\"date\":\"2024-02-29\",\"task\":{\"projects\":[\"p2\"]}"))),
                "ownership");
    }

    @Test
    void validatesCredentialsResourcesAndFiniteOptionsBeforeRemoteTraffic() throws Exception {
        for (String key :
                List.of(
                        "page_size",
                        "max_pages_per_resource",
                        "max_projects",
                        "max_rows_per_response",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms",
                        "max_retry_delay_ms")) {
            Settings s = new Settings("option-" + key);
            s.override = key;
            s.overrideValue = 0;
            fails(s, List.of(), key);
        }
        Settings token = new Settings("empty-key");
        token.override = "api_key";
        token.overrideValue = "";
        fails(token, List.of(), "api_key");
        Settings page = new Settings("page-101");
        page.page = 101;
        fails(page, List.of(), "page_size");
        for (String resource : List.of("unknown", "clients,clients")) {
            Settings s = new Settings("resource-" + resource.length());
            s.resources = resource;
            fails(s, List.of(), "resources");
        }
    }

    @Test
    void retriesOnlyEligibleGetsAndBoundsAdviceWithoutExposingCredentialsOrBodies()
            throws Exception {
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("retry-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            array("clients", null).put("status", status).put("Retry-After", "1"),
                            array("clients", null)));
            success(run(s));
            consumed(s.name, 2);
            delayAtLeast(s.name, 1000);
        }
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            array("clients", null)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings huge = new Settings("huge-advice");
        huge.retries = 3;
        fails(
                huge,
                List.of(array("clients", null).put("status", 429).put("Retry-After", "99999")),
                "retry delay exceeds");
        Settings disconnected = new Settings("disconnect");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(array("clients", null).put("mode", "disconnect"), array("clients", null)));
        success(run(disconnected));
        consumed(disconnected.name, 2);
        fails(
                new Settings("redirect"),
                List.of(array("clients", null).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsWireDecodedJsonUtf8MediaAndInvalidSuccessfulResponsesWithoutReplay()
            throws Exception {
        String empty = array("clients", null).path("response").asText(),
                exact = empty + " ".repeat(1024 - empty.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("exact-" + mode);
            s.bytes = 1024;
            program(
                    s.name,
                    List.of(array("clients", null).put("response", exact).put("mode", mode)));
            success(run(s));
            consumed(s.name, 1);
            Settings over = new Settings("over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(array("clients", null).put("response", exact + " ").put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings s = new Settings("stored-" + chunked);
            s.bytes = 1024;
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            array("clients", null)
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("gzip-" + mode);
            s.retries = 3;
            fails(s, List.of(array("clients", null).put("mode", mode)), "Everhour");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    new Settings("mime-" + mime.length()),
                    List.of(array("clients", null).put("mime", mime)),
                    "Everhour");
        fails(
                new Settings("utf8"),
                List.of(
                        array("clients", null)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw : List.of("{\"clients\":[],\"clients\":[]}", empty + " {}"))
            fails(
                    new Settings("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(array("clients", null).put("response", raw)),
                    "JSON");
        fails(
                new Settings("depth"),
                List.of(
                        array(
                                "clients",
                                null,
                                numeric(
                                        "1",
                                        ",\"nested\":" + "[".repeat(95) + "0" + "]".repeat(95)))),
                "JSON");
    }

    @Test
    void verifiesTlsAndClosesActiveSocketsBeforeCancellationAndDeadlineCleanup() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        Settings s = new Settings("cancel");
        program(s.name, List.of(array("clients", null).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.executeJob(engine, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        assertRows(s.name, List.of());
        Settings headers = new Settings("header-deadline");
        headers.timeout = 1000;
        headers.operation = 1000;
        fails(headers, List.of(array("clients", null).put("delay_ms", 2500)), "deadline");
        Settings body = new Settings("body-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(body, List.of(array("clients", null).put("mode", "trickle")), "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnect"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void restoresCommittedProjectDiscoveryWithoutFetchingProjectsAgain() throws Exception {
        Settings s = new Settings("discovery-savepoint");
        s.resources = "tasks";
        String task = text("t1", EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("projects", null, 1, 100, text("p1", "")),
                                page("tasks", "p1", 1, 100, task).put("mode", "partial")));
        program("discovery-restored", List.of(page("tasks", "p1", 1, 100, task)));
        success(s.restoreJob(engine, id));
        consumed("discovery-restored", 1);
        assertRows(s.name, List.of(expected("tasks", "p1", "t1", task)));
    }

    @Test
    void restoresPendingProjectAndOneBasedPageWithoutReplayingCommittedRows() throws Exception {
        Settings parent = new Settings("parent-savepoint");
        parent.resources = "tasks";
        String a = text("t1", ""), b = text("t2", "");
        String parentId =
                saveBlocked(
                        parent,
                        List.of(
                                page("projects", null, 1, 100, text("p1", ""), text("p2", "")),
                                page("tasks", "p1", 1, 100, a),
                                page("tasks", "p2", 1, 100, b).put("mode", "partial")));
        program("parent-restored", List.of(page("tasks", "p2", 1, 100, b)));
        success(parent.restoreJob(engine, parentId));
        consumed("parent-restored", 1);
        assertRows(
                parent.name,
                List.of(expected("tasks", "p1", "t1", a), expected("tasks", "p2", "t2", b)));
        Settings pages = new Settings("page-savepoint");
        pages.resources = "projects";
        pages.page = 1;
        String p1 = text("p1", ""), p2 = text("p2", "");
        String pageId =
                saveBlocked(
                        pages,
                        List.of(
                                page("projects", null, 1, 1, p1),
                                page("projects", null, 2, 1, p2).put("mode", "partial")));
        program(
                "page-restored",
                List.of(page("projects", null, 2, 1, p2), page("projects", null, 3, 1)));
        success(pages.restoreJob(engine, pageId));
        consumed("page-restored", 2);
        assertRows(
                pages.name,
                List.of(
                        expected("projects", "p1", "p1", p1),
                        expected("projects", "p2", "p2", p2)));
    }

    @Test
    void restoresTerminalStateWithoutHttpOrDuplicateRecords() throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/everhour-terminal.conf";
        String raw = numeric("1", EXTRA);
        program(s.name, List.of(array("clients", null, raw)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.executeJob(engine, id));
        try {
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    engine.lines(s.name + ".requests").size() == 1
                                            && engine.completedAcrossPipelines(id) >= 4);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        program("terminal-restored", List.of());
        Future<Container.ExecResult> restored = tasks.submit(() -> s.restoreJob(engine, id));
        try {
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) >= 4);
            success(engine.cancelJob(id));
            restored.get(30, TimeUnit.SECONDS);
        } finally {
            if (!restored.isDone()) {
                engine.cancelJob(id);
                restored.cancel(true);
            }
        }
        consumed("terminal-restored", 0);
        assertRows(s.name, List.of(expected("clients", null, "1", raw)));
    }

    @Test
    void checksPartialDirectoriesProjectsTasksAndTimeCopiesFullArrayDigestsAndZeroWork()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "project-partial",
                        "task-partial",
                        "time-partial",
                        "changed-prefix",
                        "changed-suffix",
                        "changed-order",
                        "changed-page-length",
                        "reordered-object")) {
            boolean project = mode.equals("project-partial"),
                    task = mode.equals("task-partial"),
                    time = mode.equals("time-partial");
            String resource = project ? "projects" : task ? "tasks" : time ? "time" : "clients",
                    parent = task ? "p1" : null;
            List<String> rows = new ArrayList<>();
            for (int i = 1; i <= 33; i++) {
                String extra = ",\"marker\":\"synthetic-response-record\"";
                rows.add(
                        project
                                ? text("p" + i, extra)
                                : task
                                        ? text("t" + i, extra)
                                        : numeric(
                                                Integer.toString(i),
                                                extra + (time ? ",\"date\":\"2024-02-29\"" : "")));
            }
            ObjectNode
                    first =
                            resource.equals("clients")
                                    ? array(resource, null, rows.toArray(new String[0]))
                                    : page(resource, parent, 1, 100, rows.toArray(new String[0])),
                    second = first.deepCopy();
            ArrayNode replay = (ArrayNode) JSON.readTree(second.path("response").asText());
            if (mode.equals("changed-prefix"))
                ((ObjectNode) replay.get(0)).put("marker", "changed");
            if (mode.equals("changed-suffix"))
                ((ObjectNode) replay.get(32)).put("marker", "changed");
            if (mode.equals("changed-order")) {
                JsonNode swap = replay.get(0);
                replay.set(0, replay.get(1));
                replay.set(1, swap);
            }
            if (mode.equals("changed-page-length"))
                replay.add(
                        JSON.readTree(numeric("34", ",\"marker\":\"synthetic-response-record\"")));
            if (mode.equals("reordered-object"))
                for (int i = 0; i < replay.size(); i++) {
                    JsonNode row = replay.get(i);
                    replay.set(
                            i,
                            JSON.createObjectNode()
                                    .put("marker", "synthetic-response-record")
                                    .set("id", row.get("id")));
                }
            second.put("response", replay.toString());
            List<ObjectNode> steps = new ArrayList<>();
            if (task) steps.add(page("projects", null, 1, 100, text("p1", "")));
            steps.add(first);
            steps.add(second);
            program("probe-" + mode, steps);
            success(engine.probe(mode));
            consumed("probe-" + mode, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String text(String id, String extra) {
        return "{\"id\":" + JSON.getNodeFactory().textNode(id) + extra + "}";
    }

    private static String numeric(String id, String extra) {
        return "{\"id\":" + id + extra + "}";
    }

    private static String timed(String id, String date) {
        return numeric(id, ",\"date\":" + JSON.getNodeFactory().textNode(date) + ",\"time\":3600");
    }

    private static JsonNode expected(String resource, String project, String id, String raw)
            throws IOException {
        ObjectNode row = JSON.createObjectNode().put("resource", resource).put("id", id);
        if (project == null) row.putNull("project_id");
        else row.put("project_id", project);
        row.set("record", JSON.readTree(raw));
        return row;
    }

    private static String fixtureProjectPath(String id) {
        if (id.equals("as:1")) return "as%3A1";
        if (id.equals("项目:1")) return "%E9%A1%B9%E7%9B%AE%3A1";
        if (id.equals("ev:2")) return "ev%3A2";
        if (id.equals("as:100 +?#")) return "as%3A100%20%2B%3F%23";
        if (id.matches("[A-Za-z0-9_-]+")) return id;
        throw new IllegalArgumentException("no literal independent path expectation");
    }

    private static ObjectNode array(String resource, String project, String... rows) {
        String path;
        switch (resource) {
            case "projects":
            case "clients":
                path = "/" + resource;
                break;
            case "users":
                path = "/team/users";
                break;
            case "time":
                path = "/team/time";
                break;
            case "tasks":
                path = "/projects/" + fixtureProjectPath(project) + "/tasks";
                break;
            case "time_records":
                path = "/projects/" + fixtureProjectPath(project) + "/time";
                break;
            default:
                throw new IllegalArgumentException("unknown independent fixture resource");
        }
        ArrayNode values = JSON.createArrayNode();
        for (String item : rows)
            try {
                values.add(JSON.readTree(item));
            } catch (IOException bad) {
                throw new IllegalArgumentException("invalid independent fixture", bad);
            }
        return JSON.createObjectNode().put("path", path).put("response", values.toString());
    }

    private static ObjectNode page(
            String resource, String project, int page, int limit, String... rows) {
        ObjectNode step = array(resource, project, rows),
                query =
                        step.putObject("query")
                                .put("limit", Integer.toString(limit))
                                .put("page", Integer.toString(page));
        if (resource.equals("time") || resource.equals("time_records"))
            query.put("from", FIRST).put("to", LAST);
        return step;
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.executeJob(engine, id));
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
        return settings.executeJob(engine, jobId());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(EverhourPeer.SECRET), "native API key leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
        consumed(settings.name, steps.size());
        assertRows(settings.name, List.of());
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
                                EverhourPeer.PASSWORD,
                                "-keypass",
                                EverhourPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EverhourPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return Files.readString(directory.resolve(name + ".pem"));
    }

    /**
     * Supplies native resources, explicit inclusive dates and finite project/page budgets.
     *
     * <p>Synthetic credentials are written as JSON in the temporary job configuration.
     */
    private static final class Settings {
        final String name;
        String trust = EverhourIT.trust,
                config = "/everhour.conf",
                resources = "clients",
                start = FIRST,
                end = LAST,
                override;
        Object overrideValue;
        int page = 100,
                pages = 10000,
                projects = 10000,
                maxRows = 20000,
                bytes = 16777216,
                connect = 10000,
                timeout = 30000,
                operation = 120000,
                retries = 0,
                retryDelay = 60000;

        Settings(String name) {
            this.name = name;
        }

        Container.ExecResult executeJob(Engine engine, String id) throws Exception {
            return runJob(engine, id, false);
        }

        Container.ExecResult restoreJob(Engine engine, String id) throws Exception {
            return runJob(engine, id, true);
        }

        private Container.ExecResult runJob(Engine engine, String id, boolean restore)
                throws Exception {
            // The container discovers plugin names in the resource before it passes CLI variables.
            Path resources = Path.of("src", "test", "resources");
            String template = Files.readString(resources.resolve(config.substring(1)));
            Path jobConfig = Files.createTempFile(resources, "everhour-job-", ".conf");
            try {
                Files.writeString(
                        jobConfig,
                        template.replace("Everhour {}", "Everhour " + source().toString()));
                String resource = "/" + jobConfig.getFileName();
                String output = "api.output=" + name;
                return restore
                        ? engine.restoreJob(resource, id, output)
                        : engine.executeJob(resource, id, output);
            } finally {
                Files.deleteIfExists(jobConfig);
            }
        }

        private ObjectNode source() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("parallelism", 1)
                            .put("plugin_output", "everhour_rows")
                            .put("api_key", EverhourPeer.SECRET)
                            .put("tls_trust_certificate", trust)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
                            .put("max_projects", projects)
                            .put("max_rows_per_response", maxRows)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (start != null) source.put("start_date", start);
            if (end != null) source.put("end_date", end);
            if (resources != null) {
                ArrayNode selected = source.putArray("resources");
                for (String resource : resources.split(",")) selected.add(resource);
            }
            if (override != null) {
                if (overrideValue instanceof Integer) source.put(override, (Integer) overrideValue);
                else source.put(override, (String) overrideValue);
            }
            return source;
        }
    }
    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/everhour-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        /** Passes the job arguments directly to the container without shell interpolation. */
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
            container.withExtraHost(EverhourPeer.HOST, "127.0.0.1");
            container.withExtraHost("everhour-trap.invalid", "127.0.0.1");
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
                stage(container, EverhourPeer.class);
                stage(container, EverhourRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Everhour fixture", failure);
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
                    EverhourPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/everhour.conf",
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
                    EverhourRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/everhour-" + name;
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
