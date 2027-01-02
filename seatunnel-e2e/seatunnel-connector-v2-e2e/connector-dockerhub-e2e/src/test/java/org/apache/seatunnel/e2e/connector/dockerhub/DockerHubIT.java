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
package org.apache.seatunnel.e2e.connector.dockerhub;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubRecoveryProbe;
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
 * Verifies anonymous Docker Hub repository listing through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures validate each native request, response envelope, time window and session
 * parent alongside a transactional sink.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DockerHubIT extends TestSuiteBase {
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
        trust = identity("trusted", DockerHubPeer.HOST);
        wrongTrust = identity("untrusted", DockerHubPeer.HOST);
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

    private static final String ROOT = "/v2/namespaces/fixture/repositories";
    private static final String FIRST = ROOT + "?page=1&page_size=10&ordering=name";
    private static final String SECOND = ROOT + "?page=2&page_size=10&ordering=name";

    @Test
    void listsPublicRepositoriesWithoutCredentialsAndPreservesNativeValues() throws Exception {
        Settings s = new Settings("public-namespace");
        s.namespace = "fixture-team";
        String a =
                "{\"name\":\"repo_a\",\"namespace\":\"fixture-team\",\"repository_type\":\"image\","
                        + "\"is_private\":false,\"description\":\"容器 Ω\",\"pull_count\":9007199254740993,"
                        + "\"star_count\":-1,\"content_types\":[\"image\",null],\"media_types\":[\"application/octet-stream\"],"
                        + "\"last_updated\":\"2026-09-01T00:00:00Z\",\"last_modified\":null,"
                        + "\"extension\":{\"exact\":123456789012345678.12345678900}}";
        String b = "{\"name\":\"repo_b\",\"namespace\":null,\"description\":null}";
        assertSearch(
                s,
                List.of(
                        get(
                                "/v2/namespaces/fixture-team/repositories?page=1&page_size=10&ordering=name",
                                page(42, null, a, b))),
                project("fixture-team", "repo_a", a),
                project("fixture-team", "repo_b", b));
    }

    @Test
    void handlesCanonicalAndRelativeContinuationsWithoutTrustingTotals() throws Exception {
        String a = repo("a"), b = repo("b"), c = repo("c");
        String next = "https://hub.docker.com" + ROOT + "?ordering=name&page=2&page_size=10";
        assertSearch(
                new Settings("relative-continuations"),
                List.of(
                        get(FIRST, page(900, next, a)),
                        get(SECOND, page(0, "?page=3", b)),
                        get(
                                ROOT + "?page=3&page_size=10&ordering=name",
                                page(null, ROOT + "?page=4&page_size=10")),
                        get(ROOT + "?page=4&page_size=10&ordering=name", page(1, null, c))),
                project("fixture", "a", a),
                project("fixture", "b", b),
                project("fixture", "c", c));
    }

    @Test
    void treatsTerminalEmptyNamespaceAndLivePageDuplicatesPrecisely() throws Exception {
        assertSearch(new Settings("empty"), List.of(get(FIRST, page(0, null))));
        String a = repo("a");
        JsonNode row = project("fixture", "a", a);
        assertSearch(
                new Settings("live-repeated"),
                List.of(get(FIRST, page(1, "?page=2", a)), get(SECOND, page(1, null, a))),
                row,
                row);
    }

    @Test
    void rejectsForeignAuthorityOtherPathsAndUntrustedQueryBeforePublishing() throws Exception {
        String[] links = {
            "https://dockerhub-trap.invalid" + ROOT + "?page=2",
            "http://hub.docker.com" + ROOT + "?page=2",
            "https://hub.docker.com:444" + ROOT + "?page=2",
            "https://alias@hub.docker.com" + ROOT + "?page=2",
            "//hub.docker.com" + ROOT + "?page=2",
            "https://hub.docker.com/v2/namespaces/other/repositories?page=2",
            ROOT + "?page=2#fragment",
            ROOT + "?page=1",
            ROOT + "?page=3",
            ROOT + "?page=2&page=2",
            ROOT + "?page=2&page_size=40",
            ROOT + "?page=2&ordering=-name",
            ROOT + "?page=2&name=spoof",
            ROOT + "?ordering=name"
        };
        for (int i = 0; i < links.length; i++) {
            fails(
                    new Settings("link-" + i),
                    List.of(get(FIRST, page(50, links[i], repo("withheld")))),
                    "continuation");
        }
    }

    @Test
    void detectsMalformedMetadataAndProviderScopeBeforeAnyOutput() throws Exception {
        fails(
                new Settings("missing-next"),
                List.of(get(FIRST, "{\"results\":[]}")),
                "invalid next page");
        fails(new Settings("negative-count"), List.of(get(FIRST, page(-1, null))), "invalid count");
        fails(
                new Settings("wrong-namespace"),
                List.of(
                        get(
                                FIRST,
                                page(
                                        2,
                                        null,
                                        repo("ok"),
                                        "{\"name\":\"out-of-scope\",\"namespace\":\"unrelated\",\"is_private\":false}"))),
                "different namespace");
        fails(
                new Settings("private-row"),
                List.of(get(FIRST, page(1, null, "{\"name\":\"unexpected\",\"is_private\":true}"))),
                "repository is not public");
        fails(
                new Settings("bad-name"),
                List.of(
                        get(
                                FIRST,
                                page(
                                        1,
                                        null,
                                        "{\"name\":\"synthetic/path\",\"is_private\":false}"))),
                "invalid name");
        Settings size = new Settings("oversized-collection");
        size.size = 1;
        fails(
                size,
                List.of(
                        get(
                                ROOT + "?page=1&page_size=1&ordering=name",
                                page(2, null, repo("a"), repo("b")))),
                "exceed page_size");
    }

    @Test
    void placesEmptyContinuationUnderTheSamePageBudget() throws Exception {
        Settings s = new Settings("page-budget");
        s.pages = 2;
        fails(
                s,
                List.of(get(FIRST, page(50, "?page=2")), get(SECOND, page(50, "?page=3"))),
                "max_pages exhausted");
    }

    @Test
    void validatesNamespacesAndLimitsBeforeConnecting() throws Exception {
        Settings invalid = new Settings("bad-namespace");
        invalid.namespace = "fixture/../elsewhere";
        fails(invalid, List.of(), "namespace must be a lowercase");
        Settings size = new Settings("invalid-page-size");
        size.size = 101;
        fails(size, List.of(), "page_size is outside");
        Settings attempts = new Settings("invalid-attempts");
        attempts.attempts = 0;
        fails(attempts, List.of(), "max_attempts is outside");
    }

    @Test
    void honorsRetryAfterAndStopsAtTheNativePermanentStatus() throws Exception {
        Settings s = new Settings("retry");
        s.attempts = 3;
        assertSearch(
                s,
                List.of(
                        get(FIRST, "").put("status", 429).put("Retry-After", "1"),
                        get(FIRST, "").put("status", 503),
                        get(FIRST, page(0, null))));
        delayAtLeast(s.name, 900);
        for (int status : List.of(400, 401, 403, 404)) {
            Settings permanent = new Settings("status-" + status);
            permanent.attempts = 3;
            fails(
                    permanent,
                    List.of(get(FIRST, "private-provider-message").put("status", status)),
                    "HTTP " + status);
        }
        Settings budget = new Settings("delay-budget");
        budget.attempts = 2;
        budget.operation = 2000;
        fails(
                budget,
                List.of(get(FIRST, "").put("status", 429).put("Retry-After", "120")),
                "retry delay exceeds request deadline");
    }

    @Test
    void honorsAdvertisedUnixQuotaResetBeforeTheNextPage() throws Exception {
        Settings s = new Settings("quota-reset");
        assertSearch(
                s,
                List.of(
                        get(FIRST, page(0, "?page=2"))
                                .put("X-RateLimit-Remaining", "0")
                                .put("reset_after_seconds", 3),
                        get(SECOND, page(0, null))));
        delayAtLeast(s.name, 1700);
    }

    @Test
    void checksTlsHostnameAndTrustAndRejectsRedirectResponses() throws Exception {
        Settings wrongAnchor = new Settings("bad-trust");
        wrongAnchor.trust = wrongTrust;
        fails(wrongAnchor, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("wrong-name");
        Settings wrongHost = new Settings("bad-hostname");
        wrongHost.trust = wrongNameTrust;
        fails(wrongHost, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("trusted");
        fails(
                new Settings("redirect"),
                List.of(get(FIRST, "").put("mode", "redirect").put("status", 308)),
                "HTTP 308");
    }

    @Test
    void boundsWireAndExpandedResponsesAndRejectsInvalidJsonOrUtf8() throws Exception {
        String a = repo("a");
        assertSearch(
                new Settings("gzip"),
                List.of(get(FIRST, page(1, null, a)).put("mode", "gzip")),
                project("fixture", "a", a));
        String huge = "{\"name\":\"a\",\"description\":\"" + "a".repeat(2000) + "\"}";
        Settings expanded = new Settings("gzip-limit");
        expanded.bytes = 1024;
        fails(
                expanded,
                List.of(get(FIRST, page(1, null, huge)).put("mode", "gzip")),
                "max_response_bytes");
        Settings wire = new Settings("wire-limit");
        wire.bytes = 1024;
        fails(wire, List.of(get(FIRST, page(1, null, huge))), "max_response_bytes");
        fails(
                new Settings("duplicate-root"),
                List.of(get(FIRST, "{\"results\":[],\"results\":[],\"next\":null}")),
                "invalid JSON response");
        fails(
                new Settings("utf8"),
                List.of(
                        get(FIRST, "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "not valid UTF-8 JSON");
    }

    @Test
    void closesStreamingResponsesOnDeadlineAndRealCancellation() throws Exception {
        Settings deadline = new Settings("deadline");
        deadline.request = 2000;
        deadline.operation = 3000;
        fails(
                deadline,
                List.of(get(FIRST, page(0, null)).put("mode", "trickle")),
                "request deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));

        Settings cancel = new Settings("cancel");
        program(cancel.name, List.of(get(FIRST, page(0, null)).put("mode", "trickle")));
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
    void restoresTheAdvertisedPageFromAnActualZetaSavepoint() throws Exception {
        Settings s = new Settings("resume-page");
        String a = repo("a"), b = repo("b");
        JsonNode first = project("fixture", "a", a);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                get(FIRST, page(20, "?page=2", a)),
                                get(SECOND, page(20, null, b)).put("mode", "partial")));
        assertRows(s.name, List.of(first));
        program("resume-tail", List.of(get(SECOND, page(4, null, b))));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("resume-tail", 1);
        assertRows(s.name, List.of(first, project("fixture", "b", b)));
    }

    @Test
    void restoresTerminalStateWithoutMakingAnotherRequest() throws Exception {
        Settings s = new Settings("terminal");
        String a = repo("a");
        List<JsonNode> wanted = List.of(project("fixture", "a", a));
        program(s.name, List.of(get(FIRST, page(1, null, a))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/dockerhub-terminal.conf", id, s.variables()));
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
                        () -> engine.restoreJob("/dockerhub-terminal.conf", id, s.variables()));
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
    void verifiesPackagedRawOffsetAndDetectsChangedRowsOrContinuation() throws Exception {
        String path = ROOT + "?page=1&page_size=40&ordering=name";
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            rows.add(repo("repo-" + i));
        }
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-order",
                        "changed-suffix",
                        "changed-next")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-order")) {
                Collections.swap(replay, 0, 1);
            } else if (mode.equals("changed-prefix") || mode.equals("changed-suffix")) {
                int index = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(index, replay.get(index).replace("description", "different_field"));
            }
            String name = "probe-" + mode;
            program(
                    name,
                    List.of(
                            get(path, page(40, null, rows.toArray(new String[0]))),
                            get(
                                    path,
                                    page(
                                            999,
                                            mode.equals("changed-next") ? "?page=2" : null,
                                            replay.toArray(new String[0])))));
            success(engine.probe(mode));
            consumed(name, 2);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static ObjectNode get(String target, String response) {
        return JSON.createObjectNode().put("target", target).put("response", response);
    }

    private static String page(Integer count, String next, String... rows) {
        return "{\"count\":"
                + count
                + ",\"next\":"
                + (next == null ? "null" : JSON.getNodeFactory().textNode(next).toString())
                + ",\"previous\":null,\"results\":["
                + String.join(",", rows)
                + "]}";
    }

    private static String repo(String name) {
        return "{\"name\":\""
                + name
                + "\",\"namespace\":\"fixture\","
                + "\"description\":\"repository Ω\",\"is_private\":false,\"pull_count\":42,\"star_count\":0}";
    }

    private static ObjectNode project(String namespace, String name, String raw)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("entity_id", namespace + "/" + name)
                        .put("namespace", namespace)
                        .put("name", name);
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
                                DockerHubPeer.PASSWORD,
                                "-keypass",
                                DockerHubPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DockerHubPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/dockerhub-peer/" + name + ".pem";
    }

    /**
     * Configures one public namespace and its finite read options.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name;
        String namespace = "fixture", trust = DockerHubIT.trust;
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int pages = 10000, size = 10;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return "/dockerhub.conf";
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.namespace=" + namespace,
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
        private static final String PEER = "/tmp/dockerhub-peer";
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
            container.withExtraHost(DockerHubPeer.HOST, "127.0.0.1");
            container.withExtraHost("dockerhub-trap.invalid", "127.0.0.1");
            container.withExtraHost("auth.docker.io", "127.0.0.1");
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
                stage(container, DockerHubPeer.class);
                stage(container, DockerHubRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java DockerHub fixture", failure);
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
                    DockerHubPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/dockerhub.conf",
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
                    DockerHubRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/dockerhub-" + name;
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
