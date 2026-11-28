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
package org.apache.seatunnel.e2e.connector.dremio;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dremio.DremioRecoveryProbe;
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
 * Verifies native Dremio catalogs through the real Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify both catalog routes, native authentication and fingerprinted
 * snapshot recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DremioIT extends TestSuiteBase {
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
        trust = identity("trusted", DremioPeer.HOST);
        wrongTrust = identity("untrusted", DremioPeer.HOST);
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

    private static final String SOFTWARE_ROUTE = "/api/v3/catalog";
    private static final String PROJECT = "73fca69a-0385-4781-8320-342a5063e492";
    private static final String CLOUD_ROUTE = "/v0/projects/" + PROJECT + "/catalog";
    private static final String HOME =
            "{\"id\":\"f79eb985-6f4e-489c-aad6-6b9e2d8bae63\",\"path\":[\"@dremio\"],\"type\":\"CONTAINER\",\"containerType\":\"HOME\"}";
    private static final String SPACE =
            "{\"id\":\"d7103f43-c52b-437f-8d38-a29778957d13\",\"path\":[\"Team.Α/数据\",\"north\",\"\ud83d\udcc1\"],\"type\":\"CONTAINER\",\"containerType\":\"SPACE\",\"tag\":\"v+tag/=\",\"createdAt\":\"2023-02-14T19:28:40.840Z\",\"stats\":{\"datasetCount\":9223372036854775808,\"ratio\":123456789012345678.12345678900},\"permissions\":[\"READ\",null],\"nullable\":null}";
    private static final String CLOUD_SOURCE =
            "{\"id\":\"81894220-d982-49d4-b59a-dfc3cfaff5ce\",\"path\":[\"project-catalog\"],\"tag\":\"v1\",\"type\":\"CONTAINER\",\"containerType\":\"SOURCE\",\"sourceChangeState\":\"NONE\"}";
    private static final String NATIVE_EXTENSION =
            "{\"id\":\"future\",\"path\":[\"externals\"],\"type\":\"NEW_ENTITY\",\"tag\":null,\"createdAt\":null,\"metadata\":{\"nested\":[false,null,[\"数据\"]]}}";

    @Test
    void readsSoftwareHomeSpaceAndFutureNativeEntitiesWithExactSchema() throws Exception {
        Settings s = new Settings("software");
        program(s.name, List.of(catalog(SOFTWARE_ROUTE, HOME, SPACE, NATIVE_EXTENSION)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name,
                List.of(
                        expected(HOME, null),
                        expected(SPACE, null),
                        expected(NATIVE_EXTENSION, null)));
    }

    @Test
    void sendsLegacySoftwareTokenWithoutASeparatorOrSecondPrefix() throws Exception {
        Settings s = new Settings("legacy");
        s.auth = "LEGACY";
        program(s.name, List.of(catalog(SOFTWARE_ROUTE, HOME).put("legacy", true)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(HOME, null)));
    }

    @Test
    void readsCloudProjectCatalogWithBearerAndCanonicalProjectUuid() throws Exception {
        Settings s = new Settings("cloud");
        s.deployment = "CLOUD";
        s.project = "73FCA69A-0385-4781-8320-342A5063E492";
        program(s.name, List.of(catalog(CLOUD_ROUTE, SPACE, CLOUD_SOURCE)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(SPACE, PROJECT), expected(CLOUD_SOURCE, PROJECT)));
    }

    @Test
    void acceptsAnEmptyCatalogAsZeroRowsWithoutFurtherRequests() throws Exception {
        Settings s = new Settings("empty");
        program(s.name, List.of(catalog(SOFTWARE_ROUTE)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of());
    }

    @Test
    void rejectsInvalidOrDuplicateEntitiesBeforePublishingAValidPrefix() throws Exception {
        List<String> bad =
                List.of(
                        HOME,
                        "null",
                        "{\"id\":1,\"path\":[\"x\"],\"type\":\"CONTAINER\"}",
                        "{\"id\":\"bad\",\"path\":[],\"type\":\"CONTAINER\"}",
                        "{\"id\":\"bad\",\"path\":[null],\"type\":\"CONTAINER\"}",
                        "{\"id\":\"bad\",\"path\":[\"\"],\"type\":\"CONTAINER\"}",
                        "{\"id\":\"bad\",\"path\":[\"x\"],\"type\":null}",
                        "{\"id\":\"bad\",\"path\":[\"x\"],\"type\":\"CONTAINER\",\"tag\":{}}",
                        "{\"id\":\"bad\",\"path\":[\"x\"],\"type\":\"CONTAINER\",\"createdAt\":0}",
                        "{\"id\":\"bad\",\"path\":[\"x\"],\"type\":\"CONTAINER\",\"containerType\":true}");
        for (int i = 0; i < bad.size(); i++) {
            Settings s = new Settings("bad-item-" + i);
            s.attempts = 3;
            fails(s, List.of(catalog(SOFTWARE_ROUTE, HOME, bad.get(i))), "catalog");
        }
    }

    @Test
    void validatesResponseShapeStrictJsonAndUnexpectedRootContinuation() throws Exception {
        List<String> invalid =
                List.of(
                        "[]",
                        "{}",
                        "{\"data\":null}",
                        "{\"data\":{}}",
                        "{\"data\":[]} {}",
                        "{\"data\":[],\"data\":[]}",
                        "{\"data\":[],\"nextPageToken\":\"private-provider-message\"}");
        for (int i = 0; i < invalid.size(); i++) {
            Settings s = new Settings("bad-root-" + i);
            s.attempts = 3;
            fails(s, List.of(step(SOFTWARE_ROUTE, invalid.get(i))), "catalog");
        }
        Settings utf8 = new Settings("bad-utf8");
        fails(
                utf8,
                List.of(
                        step(SOFTWARE_ROUTE, "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '{',
                                                            '"',
                                                            (byte) 0xc3,
                                                            '(',
                                                            '"',
                                                            ':',
                                                            '1',
                                                            '}'
                                                        }))),
                "invalid UTF-8 JSON response");
    }

    @Test
    void boundsTheWholeUnpagedArrayBeforeRowPublication() throws Exception {
        List<String> entries = new ArrayList<>();
        List<JsonNode> expected = new ArrayList<>();
        for (int i = 0; i < 50000; i++) {
            String row = numbered(i);
            entries.add(row);
            expected.add(expected(row, null));
        }
        Settings at = new Settings("row-limit");
        program(at.name, List.of(catalog(SOFTWARE_ROUTE, entries.toArray(new String[0]))));
        success(run(at));
        consumed(at.name, 1);
        assertRows(at.name, expected);
        entries.add(numbered(50000));
        Settings over = new Settings("over-row-limit");
        fails(
                over,
                List.of(catalog(SOFTWARE_ROUTE, entries.toArray(new String[0]))),
                "50000 row limit");
    }

    @Test
    void enforcesDecodedByteLimitsAndRejectsWrongMimeAndDamagedCompression() throws Exception {
        Settings good = new Settings("gzip");
        program(good.name, List.of(catalog(SOFTWARE_ROUTE, SPACE).put("mode", "gzip")));
        success(run(good));
        consumed(good.name, 1);
        assertRows(good.name, List.of(expected(SPACE, null)));
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("size-" + mode);
            s.bytes = 1024;
            String item =
                    "{\"id\":\"id\",\"path\":[\"space\"],\"type\":\"CONTAINER\",\"data\":\""
                            + "数".repeat(400)
                            + "\"}";
            fails(
                    s,
                    List.of(catalog(SOFTWARE_ROUTE, item).put("mode", mode)),
                    "max_response_bytes");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings(mode);
            s.attempts = 3;
            fails(
                    s,
                    List.of(catalog(SOFTWARE_ROUTE, SPACE).put("mode", mode)),
                    "complete HTTPS response body");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1")) {
            Settings s = new Settings(mime.startsWith("text") ? "html" : "charset");
            fails(s, List.of(catalog(SOFTWARE_ROUTE).put("mime", mime)), "Content-Type");
        }
        Settings compressed = new Settings("unexpected-compression");
        fails(
                compressed,
                List.of(catalog(SOFTWARE_ROUTE).put("encoding", "br")),
                "unsupported response compression");
    }

    @Test
    void retriesThrottleAndUnavailableButKeepsAllAttemptsInsideOneDeadline() throws Exception {
        for (String mode : List.of("seconds", "date", "zero", "network")) {
            Settings s = new Settings("retry-" + mode);
            s.attempts = 2;
            ObjectNode retry = step(SOFTWARE_ROUTE, "private-provider-message");
            if (mode.equals("seconds")) retry.put("status", 429).put("Retry-After", "1");
            if (mode.equals("date")) retry.put("status", 429).put("retry_after_date_seconds", 3);
            if (mode.equals("zero")) retry.put("status", 503).put("Retry-After", "0");
            if (mode.equals("network")) retry.put("mode", "disconnect");
            program(s.name, List.of(retry, catalog(SOFTWARE_ROUTE, HOME)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, List.of(expected(HOME, null)));
            delayAtLeast(s.name, mode.equals("date") ? 1500 : mode.equals("seconds") ? 900 : 175);
        }
        Settings longWait = new Settings("wait-outside-deadline");
        longWait.timeout = 1500;
        longWait.attempts = 2;
        fails(
                longWait,
                List.of(
                        step(SOFTWARE_ROUTE, "")
                                .put("status", 503)
                                .put("Retry-After", "99999999999999999999999")),
                "retry delay exceeds request deadline");
        Settings duplicate = new Settings("ambiguous-retry");
        duplicate.attempts = 2;
        ObjectNode retry = step(SOFTWARE_ROUTE, "").put("status", 503);
        retry.putArray("Retry-After").add("0").add("1");
        fails(duplicate, List.of(retry), "invalid Retry-After");
    }

    @Test
    void failsPermanentErrorsAndRedirectsWithoutLeakingTokensOrBodies() throws Exception {
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.attempts = 3;
            fails(
                    s,
                    List.of(step(SOFTWARE_ROUTE, "private-provider-message").put("status", status)),
                    "HTTP " + status);
        }
        Settings s = new Settings("redirect");
        s.attempts = 3;
        fails(
                s,
                List.of(step(SOFTWARE_ROUTE, "").put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void rejectsWrongTrustAndWrongHostnameBeforeAuthenticatedTraffic() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "TLS certificate or hostname validation failed");
        selectIdentity("wrong-name");
        Settings wrongName = new Settings("wrong-name");
        wrongName.trust = wrongNameTrust;
        fails(wrongName, List.of(), "TLS certificate or hostname validation failed");
        selectIdentity("trusted");
    }

    @Test
    void rejectsInvalidDeploymentOptionsBeforeAnyRequest() throws Exception {
        Object[][] options = {
            {"token", "_dremionot-raw"},
            {"token", "invalid whitespace"},
            {"endpoint", "http://dremio-fixture.invalid"},
            {"endpoint", "https://user:secret@dremio-fixture.invalid"},
            {"endpoint", "https://dremio-fixture.invalid/api"},
            {"endpoint", "https://app.dremio.cloud"},
            {"trust_certificate", "broken"},
            {"project_id", PROJECT},
            {"max_attempts", 0},
            {"request_timeout_ms", 99},
            {"max_response_bytes", 1023}
        };
        for (int i = 0; i < options.length; i++) {
            Settings s = new Settings("invalid-" + i);
            s.override = options[i][0].toString();
            s.overrideValue = options[i][1];
            fails(s, List.of(), s.override);
        }
        Settings missing = new Settings("cloud-no-project");
        missing.deployment = "CLOUD";
        fails(missing, List.of(), "project_id");
        Settings wrongProject = new Settings("cloud-invalid-project");
        wrongProject.deployment = "CLOUD";
        wrongProject.project = "1-1-1-1-1";
        fails(wrongProject, List.of(), "project_id");
        Settings cloudLegacy = new Settings("cloud-legacy");
        cloudLegacy.deployment = "CLOUD";
        cloudLegacy.auth = "LEGACY";
        cloudLegacy.project = PROJECT;
        fails(cloudLegacy, List.of(), "auth_scheme");
        Settings noTrust = new Settings("cloud-no-trust");
        noTrust.deployment = "CLOUD";
        noTrust.project = PROJECT;
        noTrust.trust = null;
        fails(noTrust, List.of(), "trust_certificate");
        Settings tooManyReaders = new Settings("too-many-readers");
        tooManyReaders.override = "parallelism";
        tooManyReaders.overrideValue = 2;
        fails(tooManyReaders, List.of(), "requires source parallelism 1");
    }

    @Test
    void stopsTrickleResponsesAndCancelsAnInFlightJobWithoutRetryingOrPublishing()
            throws Exception {
        Settings deadline = new Settings("deadline");
        deadline.timeout = 1500;
        deadline.attempts = 3;
        fails(deadline, List.of(step(SOFTWARE_ROUTE, "{").put("mode", "trickle")), "request");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));
        Settings s = new Settings("cancel");
        program(s.name, List.of(catalog(SOFTWARE_ROUTE, SPACE).put("mode", "partial")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
            consumed(s.name, 1);
            assertRows(s.name, List.of());
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresAnInflightNativeCatalogFromAnActualSavepoint() throws Exception {
        Settings s = new Settings("inflight");
        s.deployment = "CLOUD";
        s.project = PROJECT;
        String id = saveBlocked(s, List.of(catalog(CLOUD_ROUTE, SPACE).put("mode", "partial")));
        assertRows(s.name, List.of());
        program("inflight-restored", List.of(catalog(CLOUD_ROUTE, SPACE)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("inflight-restored", 1);
        assertRows(s.name, List.of(expected(SPACE, PROJECT)));
    }

    @Test
    void rejectsRestoreWithChangedCloudScopeBeforeApproachingThePeer() throws Exception {
        Settings s = new Settings("scope-original");
        s.deployment = "CLOUD";
        s.project = PROJECT;
        String id = saveBlocked(s, List.of(catalog(CLOUD_ROUTE, SPACE).put("mode", "partial")));
        s.project = "f253bf3d-22fd-45fb-bf72-41ee478569ab";
        program("scope-changed", List.of());
        Container.ExecResult result = engine.restoreJob(s.file(), id, s.variables());
        assertTrue(result.getExitCode() != 0, result.getStdout());
        assertTrue(
                (result.getStdout() + result.getStderr()).contains("read scope changed"),
                result.getStdout());
        consumed("scope-changed", 0);
        assertRows(s.name, List.of());
    }

    @Test
    void restoresTerminalCatalogWithoutNetworkOrDuplicateOutput() throws Exception {
        Settings s = new Settings("terminal");
        s.config = "/dremio-terminal.conf";
        program(s.name, List.of(catalog(SOFTWARE_ROUTE, HOME)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, List.of(expected(HOME, null))));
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
                tasks.submit(() -> engine.restoreJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, List.of(expected(HOME, null)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void checksExactPartialSnapshotReplayAndZeroWorkWithPackagedReaders() throws Exception {
        List<String> input = new ArrayList<>();
        for (int i = 0; i < 33; i++) input.add(numbered(i));
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "reordered-array")) {
            List<String> replay = new ArrayList<>(input);
            if (mode.equals("changed-prefix")) replay.set(0, numbered(100));
            if (mode.equals("changed-suffix")) replay.set(32, numbered(132));
            if (mode.equals("reordered-array")) Collections.swap(replay, 0, 1);
            if (mode.equals("reordered-object")) {
                replay.set(
                        0,
                        "{\"marker\":\"synthetic-catalog-payload\",\"path\":[\"F0\"],\"type\":\"CONTAINER\",\"id\":\"id-0\"}");
            }
            String name = "probe-" + mode;
            program(
                    name,
                    List.of(
                            catalog(SOFTWARE_ROUTE, input.toArray(new String[0])),
                            catalog(SOFTWARE_ROUTE, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 2);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String numbered(int id) {
        return "{\"id\":\"id-"
                + id
                + "\",\"path\":[\"F"
                + id
                + "\"],\"type\":\"CONTAINER\",\"marker\":\"synthetic-catalog-payload\"}";
    }

    private static JsonNode expected(String raw, String project) throws IOException {
        JsonNode entity = JSON.readTree(raw);
        ObjectNode row = JSON.createObjectNode();
        row.set("id", entity.path("id"));
        row.set("path", entity.path("path"));
        row.set("type", entity.path("type"));
        row.put("container_type", entity.path("containerType").textValue());
        row.put("tag", entity.path("tag").textValue());
        row.put("created_at", entity.path("createdAt").textValue());
        row.put("project_id", project);
        row.set("payload", entity);
        return row;
    }

    private static ObjectNode step(String route, String response) {
        return JSON.createObjectNode().put("path", route).put("response", response);
    }

    private static ObjectNode catalog(String route, String... entities) {
        return step(route, "{\"data\":[" + String.join(",", entities) + "]}");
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
            assertTrue(parsed.isObject() && parsed.size() == 8, line);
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
        return engine.executeJob(settings.file(), jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DremioPeer.SECRET), "client secret leaked");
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
                                DremioPeer.PASSWORD,
                                "-keypass",
                                DremioPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DremioPeer.PASSWORD.toCharArray());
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
     * Supplies a complete source object as an argument vector for the test job.
     *
     * <p>The inline trust is private to the synthetic origin and source parallelism defaults to
     * one.
     */
    private static final class Settings {
        final String name;
        String trust = DremioIT.trust;
        String config = "/dremio.conf";
        String deployment;
        String auth;
        String project;
        String override;
        Object overrideValue;
        int timeout = 60000;
        int attempts = 1;
        int bytes = 16777216;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        String[] variables() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_name", "Dremio")
                            .put("parallelism", 1)
                            .put("result_table_name", "dremio_rows")
                            .put("token", DremioPeer.SECRET)
                            .put("endpoint", "https://" + DremioPeer.HOST)
                            .put("request_timeout_ms", timeout)
                            .put("max_attempts", attempts)
                            .put("max_response_bytes", bytes);
            if (trust != null) source.put("trust_certificate", trust);
            if (deployment != null) source.put("deployment", deployment);
            if (auth != null) source.put("auth_scheme", auth);
            if (project != null) source.put("project_id", project);
            if (override != null) {
                if (overrideValue instanceof Integer) source.put(override, (Integer) overrideValue);
                else source.put(override, (String) overrideValue);
            }
            return new String[] {"api.output=" + name, "api.source=" + source};
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/dremio-peer";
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
            container.withExtraHost(DremioPeer.HOST, "127.0.0.1");
            container.withExtraHost("dremio-trap.invalid", "127.0.0.1");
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
                stage(container, DremioPeer.class);
                stage(container, DremioRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Dremio fixture", failure);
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
                    DremioPeer.class.getName(),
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
                    DremioRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/dremio-" + name;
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
