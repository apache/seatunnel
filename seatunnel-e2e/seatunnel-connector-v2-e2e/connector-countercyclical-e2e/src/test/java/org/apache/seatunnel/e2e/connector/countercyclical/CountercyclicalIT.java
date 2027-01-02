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
package org.apache.seatunnel.e2e.connector.countercyclical;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalRecoveryProbe;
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
 * Verifies native Countercyclical workspace reads through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures validate GET pages, response limits and checkpoint-safe offsets with an
 * end-to-end sink.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CountercyclicalIT extends TestSuiteBase {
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
        trust = identity("trusted", CountercyclicalPeer.HOST);
        wrongTrust = identity("untrusted", CountercyclicalPeer.HOST);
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

    private static final String PRECISE =
            ",\"unknown\":null,\"metrics\":{\"money\":123456789012345678.12345678900,"
                    + "\"big\":9223372036854775808,\"sequence\":[false,null,{\"u\":\"\u8d22\u52a1\"}]}";

    @Test
    void exportsBothDocumentedRootArraysAndPreservesFinancialAndMemoValues() throws Exception {
        Settings investments = new Settings("portfolio", "investments");
        String investment =
                row(
                        "investment-opaque/\u6d41",
                        ",\"name\":\"Blue Ridge\",\"folder\":{\"id\":\"folder\"},\"sector\":null"
                                + PRECISE);
        assertSearch(
                investments,
                List.of(step(investments, 1, investment), step(investments, 2)),
                investment);

        Settings memos = new Settings("memos", "memos");
        String memo =
                row(
                        "memo-64",
                        ",\"title\":\"Investment Review\",\"body\":\"<p>HTML</p><img src='https://countercyclical-trap.invalid/ignored'>\","
                                + "\"archived\":false,\"deletedAt\":null");
        assertSearch(memos, List.of(step(memos, 1, memo), step(memos, 2)), memo);
    }

    @Test
    void continuesAcrossServiceClampedPagesAndIgnoresBodyAndHeaderLinks() throws Exception {
        Settings s = new Settings("clamped", "investments");
        s.size = 50;
        String
                a =
                        row(
                                "a",
                                ",\"links\":{\"next\":\"https://countercyclical-trap.invalid/ignore\"}"),
                b = row("b", PRECISE),
                c = row("C", ",\"active\":false");
        assertSearch(
                s,
                List.of(
                        step(s, 1, a)
                                .put(
                                        "Link",
                                        "<https://countercyclical-trap.invalid/ignore>; rel=next"),
                        step(s, 2, b, c),
                        step(s, 3)),
                a,
                b,
                c);
    }

    @Test
    void endsOnlyAtAnExplicitEmptyResultAndHonorsPageBudget() throws Exception {
        Settings empty = new Settings("empty", "memos");
        empty.pages = 1;
        assertSearch(empty, List.of(step(empty, 1)));
        Settings bounded = new Settings("bounded", "memos");
        bounded.pages = 1;
        program(bounded.name, List.of(step(bounded, 1, row("first", ""))));
        assertSafeFailure(run(bounded), "max_pages exhausted before the empty terminal page");
        consumed(bounded.name, 1);
    }

    @Test
    void rejectsRepeatedRecentPagesAndChangedAdjacentDuplicateIdentities() throws Exception {
        Settings loop = new Settings("loop", "investments");
        String a = row("a", ""), b = row("b", PRECISE);
        program(loop.name, List.of(step(loop, 1, a), step(loop, 2, b), step(loop, 3, a)));
        assertSafeFailure(run(loop), "provider repeated a recent nonempty page");
        consumed(loop.name, 3);

        Settings overlap = new Settings("overlap", "investments");
        program(overlap.name, List.of(step(overlap, 1, a), step(overlap, 2, row("a", PRECISE))));
        assertSafeFailure(run(overlap), "provider repeated an id across adjacent pages");
        consumed(overlap.name, 2);
    }

    @Test
    void validatesEveryRecordBeforePublishingAPagePrefix() throws Exception {
        List<String> variants =
                List.of(
                        "{\"id\":12}",
                        "{\"id\":null}",
                        "{\"id\":\" \"}",
                        "{}",
                        "null",
                        row("bad\\u0001", ""),
                        row("a", ",\"different\":true"));
        List<String> reasons =
                List.of(
                        "invalid or missing string id",
                        "invalid or missing string id",
                        "invalid or missing string id",
                        "invalid or missing string id",
                        "page records must be JSON objects",
                        "invalid or missing string id",
                        "response repeats an id within the page");
        for (int i = 0; i < variants.size(); i++) {
            Settings s = new Settings("id-" + i, "investments");
            fails(s, List.of(step(s, 1, row("a", ""), variants.get(i))), reasons.get(i));
        }
        Settings over = new Settings("size", "memos");
        over.size = 1;
        fails(
                over,
                List.of(step(over, 1, row("a", ""), row("b", ""))),
                "response exceeds the requested page_size");
    }

    @Test
    void rejectsInvalidCredentialsResourceAndBoundsWithoutHttp() throws Exception {
        Settings token = new Settings("invalid-token", "investments");
        token.token = "contains whitespace";
        fails(token, List.of(), "token must be a nonblank visible ASCII API key");
        Settings legacy = new Settings("legacy-resource", "valuations");
        fails(legacy, List.of(), "resource must be investments or memos");
        Settings page = new Settings("invalid-page", "memos");
        page.size = 201;
        fails(page, List.of(), "page_size is outside the permitted range");
        Settings budget = new Settings("invalid-budget", "memos");
        budget.pages = 0;
        fails(budget, List.of(), "max_pages is outside the permitted range");
    }

    @Test
    void surfacesPermanentProviderErrorsWithoutLoggingKeyOrPayload() throws Exception {
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("http-" + status, "investments");
            s.attempts = 3;
            fails(
                    s,
                    List.of(
                            step(s, 1)
                                    .put("status", status)
                                    .put("response", "{\"error\":\"private-provider-message\"}")),
                    "HTTP " + status);
        }
    }

    @Test
    void honorsTheVendorAbsoluteResetAndDeltaRetryAfterIndependently() throws Exception {
        Settings reset = new Settings("retry-reset", "investments");
        reset.attempts = 2;
        String a = row("slow", "");
        assertSearch(
                reset,
                List.of(
                        step(reset, 1).put("status", 429).put("reset_offset_seconds", 2),
                        step(reset, 1, a),
                        step(reset, 2)),
                a);
        delayAtLeast(reset.name, 950);
        Settings delta = new Settings("retry-delta", "memos");
        delta.attempts = 2;
        assertSearch(
                delta,
                List.of(
                        step(delta, 1)
                                .put("status", 429)
                                .put("Retry-After", "1")
                                .put("reset_offset_seconds", -1),
                        step(delta, 1)),
                new String[0]);
        delayAtLeast(delta.name, 950);
    }

    @Test
    void retriesTemporaryReadsAndFailsAnExhaustedRetrySchedule() throws Exception {
        Settings transport = new Settings("transport", "investments");
        transport.attempts = 2;
        assertSearch(
                transport,
                List.of(step(transport, 1).put("mode", "disconnect"), step(transport, 1)));
        Settings transientFailure = new Settings("exhaustion", "memos");
        transientFailure.attempts = 2;
        fails(
                transientFailure,
                List.of(
                        step(transientFailure, 1).put("status", 503),
                        step(transientFailure, 1).put("status", 503)),
                "retry limit reached after HTTP 503");
        Settings cap = new Settings("retry-budget", "memos");
        cap.operation = 2500;
        cap.attempts = 4;
        fails(
                cap,
                List.of(step(cap, 1).put("status", 429).put("Retry-After", "300")),
                "retry delay exceeds request deadline");
    }

    @Test
    void acceptsGzipAndBoundsCompressedAndExpandedBytePaths() throws Exception {
        Settings ok = new Settings("gzip", "memos");
        String a = row("gzip", PRECISE);
        assertSearch(ok, List.of(step(ok, 1, a).put("mode", "gzip"), step(ok, 2)), a);
        for (String mode : List.of("gzip", "json")) {
            Settings limited = new Settings("response-byte-limit-" + mode, "investments");
            limited.bytes = 1024;
            String large = row("large", ",\"padding\":\"" + "a".repeat(5000) + "\"");
            fails(
                    limited,
                    List.of(step(limited, 1, large).put("mode", mode)),
                    "response exceeds max_response_bytes");
        }
    }

    @Test
    void rejectsDuplicateTrailingMalformedUtf8AndNonArrayResponses() throws Exception {
        List<String> malformed =
                List.of(
                        "{\"items\":[]}",
                        "[] []",
                        "[{\"id\":1,\"id\":2}]",
                        "[",
                        "[{\"id\":\"a\",\"text\":\"_\"}]");
        for (int i = 0; i < malformed.size(); i++) {
            Settings s = new Settings("malformed-" + i, "memos");
            ObjectNode response = step(s, 1).put("response", malformed.get(i));
            String reason = i == 0 ? "response must be a root JSON array" : "invalid JSON response";
            if (i == 4) {
                byte[] bytes = malformed.get(i).getBytes(StandardCharsets.UTF_8);
                bytes[bytes.length - 4] = (byte) 0xff;
                response.put("bytes", Base64.getEncoder().encodeToString(bytes));
                reason = "response is not valid UTF-8 JSON";
            }
            fails(s, List.of(response), reason);
        }
        Settings coding = new Settings("enc-unsupported", "memos");
        fails(
                coding,
                List.of(step(coding, 1).put("encoding", "br")),
                "unsupported Content-Encoding");
    }

    @Test
    void verifiesCertificateAndHostnameAndRejectsRedirectWithoutCredentialForwarding()
            throws Exception {
        Settings untrusted = new Settings("untrusted", "investments");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("wrong-name");
        Settings mismatch = new Settings("mismatch", "memos");
        mismatch.trust = wrongNameTrust;
        fails(mismatch, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("trusted");
        Settings redirect = new Settings("redirect", "investments");
        fails(
                redirect,
                List.of(step(redirect, 1).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void closesAnActiveBodyAtItsOverallRequestDeadline() throws Exception {
        Settings s = new Settings("continuously-streaming-body", "investments");
        s.operation = 3000;
        s.request = 2000;
        fails(s, List.of(step(s, 1).put("mode", "trickle")), "request deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
    }

    @Test
    void cancelsRealJobWithoutPublishingAnIncompletePage() throws Exception {
        Settings s = new Settings("cancel", "memos");
        program(s.name, List.of(step(s, 1, row("incomplete", "")).put("mode", "trickle")));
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
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresPendingPageWithoutRepeatingTheCompletedShortPage() throws Exception {
        Settings s = new Settings("page-savepoint", "investments");
        String a = row("complete", PRECISE);
        String b = row("pending", ",\"visible\":false");
        String id = saveBlocked(s, List.of(step(s, 1, a), step(s, 2, b).put("mode", "partial")));
        assertRows(s.name, expected(a));
        program("page-restored", List.of(step(s, 2, b), step(s, 3)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("page-restored", 2);
        assertRows(s.name, expected(a, b));
    }

    @Test
    void restoresAFinishedResourceWithoutAnyAdditionalHttpRequests() throws Exception {
        Settings s = new Settings("terminal", "memos");
        String providerRow = row("already-done", PRECISE);
        List<JsonNode> wanted = expected(providerRow);
        program(s.name, List.of(step(s, 1, providerRow), step(s, 2)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () ->
                                engine.executeJob(
                                        "/countercyclical-terminal.conf", id, s.variables()));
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
                        () ->
                                engine.restoreJob(
                                        "/countercyclical-terminal.conf", id, s.variables()));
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
    void probesTheActualPackagedReaderAtThe32RowPublicationBoundary() throws Exception {
        Settings s = new Settings("probe", "investments");
        s.size = 40;
        List<String> original = new ArrayList<>();
        for (int i = 1; i <= 33; i++) {
            original.add(row("asset-" + i, ",\"detail\":\"synthetic-provider-record\""));
        }
        String[] raw = original.toArray(new String[0]);
        for (String mode : List.of("resume", "changed-prefix", "changed-suffix", "changed-order")) {
            List<String> replay = new ArrayList<>(original);
            if (mode.equals("changed-order")) {
                Collections.swap(replay, 0, 1);
            } else if (mode.startsWith("changed")) {
                int index = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(
                        index, replay.get(index).replace("synthetic-provider-record", "changed"));
            }
            String name = "probe-" + mode;
            List<ObjectNode> script =
                    new ArrayList<>(
                            List.of(step(s, 1, raw), step(s, 1, replay.toArray(new String[0]))));
            if (mode.equals("resume")) {
                script.add(step(s, 2));
            }
            program(name, script);
            success(engine.probe(mode));
            consumed(name, script.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static ObjectNode step(Settings settings, int page, String... records) {
        return JSON.createObjectNode()
                .put("path", "/v1/" + settings.resource)
                .put("query", "page=" + page + "&limit=" + settings.size)
                .put("response", "[" + String.join(",", records) + "]");
    }

    private static String row(String id, String extra) {
        return "{\"id\":\"" + id + "\"" + extra + "}";
    }

    private static List<JsonNode> expected(String... records) throws IOException {
        List<JsonNode> rows = new ArrayList<>();
        for (String record : records) {
            JsonNode data = JSON.readTree(record);
            ObjectNode row = JSON.createObjectNode().put("entity_id", data.path("id").textValue());
            row.set("data", data);
            rows.add(row);
        }
        return rows;
    }

    private void assertSearch(Settings settings, List<ObjectNode> steps, String... records)
            throws Exception {
        program(settings.name, steps);
        success(run(settings));
        consumed(settings.name, steps.size());
        assertRows(settings.name, expected(records));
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
            assertTrue(parsed.isObject() && parsed.size() == 2, line);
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
        assertFalse(output.contains(CountercyclicalPeer.SECRET), "token leaked");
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
                                CountercyclicalPeer.PASSWORD,
                                "-keypass",
                                CountercyclicalPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CountercyclicalPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/countercyclical-peer/" + name + ".pem";
    }

    /**
     * Configures one bounded workspace read and its synthetic API key.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name, resource;
        String token = CountercyclicalPeer.SECRET,
                trust = CountercyclicalIT.trust,
                config = "/countercyclical.conf";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int pages = 10000, size = 100;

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
        private static final String PEER = "/tmp/countercyclical-peer";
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
            container.withExtraHost(CountercyclicalPeer.HOST, "127.0.0.1");
            container.withExtraHost("countercyclical-trap.invalid", "127.0.0.1");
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
                stage(container, CountercyclicalPeer.class);
                stage(container, CountercyclicalRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Countercyclical fixture", failure);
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
                    CountercyclicalPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/countercyclical.conf",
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
                            + "/libs/*:/tmp/seatunnel/lib/*:/tmp/seatunnel/connectors/*:/tmp/seatunnel/starter/seatunnel-starter.jar",
                    CountercyclicalRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/countercyclical-" + name;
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
