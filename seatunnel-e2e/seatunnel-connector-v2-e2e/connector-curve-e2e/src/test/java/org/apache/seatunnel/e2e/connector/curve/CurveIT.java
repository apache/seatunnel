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
package org.apache.seatunnel.e2e.connector.curve;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.curve.CurveRecoveryProbe;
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
import java.util.Arrays;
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
 * Verifies one native Curve chain aggregate through the real Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures exercise full-document validation, bounded decoding and real
 * savepoint recovery without contacting a customer deployment.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CurveIT extends TestSuiteBase {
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
        trust = identity("trusted", CurvePeer.HOST + ",dns:" + CurvePeer.PRO);
        wrongTrust = identity("untrusted", CurvePeer.HOST);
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

    private static final String RECORD = "{\"tvl\":[null,{},\"INVALID\"]}";
    private static final String NATIVE =
            "{\"tvl\":[null,{}, {\"date\":null,\"totalLiquidityUSD\":null},"
                    + "{\"date\":-1.25,\"totalLiquidityUSD\":1.2300e+02,\"tiny\":1e-1000}],"
                    + "\"tokens\":{\"数据\":[null,false,0]},\"tokensInUsd\":[],\"unknown\":{\"nested\":[1,2]}}";

    @Test
    void usesThePublicEndpointWithoutAKeyAndPreservesOneWholeNativeAggregate() throws Exception {
        Settings s = new Settings("public-native");
        program(s.name, List.of(step(NATIVE)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(NATIVE)));
        String raw = JSON.readTree(engine.rows(s.name).get(0)).path("record").textValue();
        assertTrue(raw.contains("1.2300e+02") && raw.contains("1e-1000"), raw);
    }

    @Test
    void keepsProCredentialsOnTheNativeProHostAndNeverFallsBackAfterRejection() throws Exception {
        Settings ok = new Settings("pro-native");
        ok.pro = true;
        program(ok.name, List.of(step("{}").put("pro", true)));
        success(run(ok));
        consumed(ok.name, 1);
        assertRows(ok.name, List.of(expected("{}")));
        for (int status : List.of(401, 402, 403)) {
            Settings denied = new Settings("pro-denied-" + status);
            denied.pro = true;
            denied.retries = 2;
            fails(
                    denied,
                    List.of(step("{}").put("pro", true).put("status", status)),
                    "HTTP " + status);
        }
        Settings wrong = new Settings("pro-wrong-key");
        wrong.pro = true;
        wrong.retries = 3;
        fails(
                wrong,
                List.of(
                        JSON.createObjectNode()
                                .put("pro", true)
                                .put("status", 500)
                                .put("response", "{\"error\":\"API Key is wrong\"}")),
                "Pro API key was rejected");
        Settings transientError = new Settings("pro-transient");
        transientError.pro = true;
        transientError.retries = 1;
        program(
                transientError.name,
                List.of(
                        JSON.createObjectNode()
                                .put("pro", true)
                                .put("status", 500)
                                .put("response", "{\"error\":\"private-provider-message\"}"),
                        step("{}").put("pro", true)));
        success(run(transientError));
        consumed(transientError.name, 2);
        assertRows(transientError.name, List.of(expected("{}")));
    }

    @Test
    void preservesAbsentNullAndEmptyHistoriesInsteadOfInventingTimeSeriesRows() throws Exception {
        int index = 0;
        for (String record :
                List.of(
                        "{}",
                        "{\"tvl\":null}",
                        "{\"tvl\":[]}",
                        "{\"tvl\":[null,{}, {\"date\":0}, {\"totalLiquidityUSD\":-2.5}]}")) {
            Settings s = new Settings("nullable-" + index++);
            program(s.name, List.of(step(record)));
            success(run(s));
            consumed(s.name, 1);
            assertRows(s.name, List.of(expected(record)));
        }
    }

    @Test
    void streamsThirtyTwoMiBOfUnrelatedArraysBeforeAndAfterTheSelectedChain() throws Exception {
        for (boolean first : List.of(true, false)) {
            Settings s = new Settings("large-" + first);
            program(
                    s.name,
                    List.of(
                            JSON.createObjectNode()
                                    .put("mode", first ? "large" : "large_gzip")
                                    .put("selected_first", first)
                                    .put("record", NATIVE)));
            success(run(s));
            consumed(s.name, 1);
            assertRows(s.name, List.of(expected(NATIVE)));
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> !engine.lines(s.name + ".sizes").isEmpty());
            String[] counts = engine.lines(s.name + ".sizes").get(0).split(" ");
            assertTrue(Long.parseLong(counts[1]) > 32L * 1024 * 1024, String.join(" ", counts));
        }
    }

    @Test
    void boundsDecodedCompressedInputIndependentlyFromItsSmallWireRepresentation()
            throws Exception {
        Settings s = new Settings("decoded-budget");
        s.bytes = 4096;
        String response =
                "{\"chainTvls\":{\"Plume Mainnet\":{}},\"ignored\":\"" + "x".repeat(5000) + "\"}";
        fails(
                s,
                List.of(JSON.createObjectNode().put("response", response).put("mode", "gzip")),
                "decoded response exceeds max_response_bytes");
        String[] counts = engine.lines(s.name + ".sizes").get(0).split(" ");
        assertTrue(Long.parseLong(counts[0]) < s.bytes && Long.parseLong(counts[1]) > s.bytes);
    }

    @Test
    void boundsWireInputEvenWhenTheDecodedJsonFitsItsSeparateBudget() throws Exception {
        for (boolean chunked : List.of(false, true)) {
            Settings s = new Settings("wire-budget-" + chunked);
            s.bytes = 4096;
            String prefix = "{\"chainTvls\":{\"Plume Mainnet\":{}},\"ignored\":\"", suffix = "\"}";
            String response =
                    prefix + "x".repeat(4090 - prefix.length() - suffix.length()) + suffix;
            fails(
                    s,
                    List.of(
                            JSON.createObjectNode()
                                    .put("response", response)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds max_response_bytes");
            String[] counts = engine.lines(s.name + ".sizes").get(0).split(" ");
            assertTrue(Long.parseLong(counts[0]) > s.bytes && Long.parseLong(counts[1]) <= s.bytes);
        }
    }

    @Test
    void boundsTheSelectedRecordWithoutMistakingItForTheWholeResponseBudget() throws Exception {
        Settings s = new Settings("record-budget");
        s.bytes = 4096;
        s.record = 256;
        fails(
                s,
                List.of(step("{\"extension\":\"" + "x".repeat(300) + "\"}")),
                "selected chain exceeds max_record_bytes");
    }

    @Test
    void rejectsMissingOrMalformedNativeStructuresBeforePublishingAnyAggregate() throws Exception {
        String[][] bad = {
            {"{}", "missing Plume Mainnet chain"},
            {"{\"chainTvls\":[]}", "chainTvls must be an object"},
            {"{\"chainTvls\":{\"other\":{}}}", "missing Plume Mainnet chain"},
            {"{\"chainTvls\":{\"Plume Mainnet\":null}}", "Plume Mainnet must be an object"},
            {document("{\"tvl\":{}}"), "tvl must be an array or null"},
            {document(RECORD), "TVL point must be an object or null"},
            {
                document("{\"tvl\":[{\"date\":\"123\"}]}"),
                "TVL date and liquidity must be numeric or null"
            },
            {
                document("{\"tvl\":[{\"totalLiquidityUSD\":false}]}"),
                "TVL date and liquidity must be numeric or null"
            }
        };
        for (int i = 0; i < bad.length; i++)
            fails(
                    new Settings("invalid-native-" + i),
                    List.of(JSON.createObjectNode().put("response", bad[i][0])),
                    bad[i][1]);
    }

    @Test
    void validatesTheEntireDocumentIncludingSuffixDuplicatesTrailingBytesAndUtf8()
            throws Exception {
        String valid = document("{}");
        String[] invalid = {
            valid + " {}",
            valid.substring(0, valid.length() - 1),
            valid.substring(0, valid.length() - 1) + ",\"ignored\":[1,]}",
            "{\"chainTvls\":{\"Plume Mainnet\":{},\"Plume Mainnet\":{}}}",
            "{\"chainTvls\":{\"Plume Mainnet\":{}},\"ignored\":{\"x\":1,\"x\":2}}"
        };
        for (int i = 0; i < invalid.length; i++)
            fails(
                    new Settings("invalid-json-" + i),
                    List.of(JSON.createObjectNode().put("response", invalid[i])),
                    i == 0 ? "unexpected trailing JSON" : "invalid JSON response");
        byte[] prefix =
                (valid.substring(0, valid.length() - 1) + ",\"bad\":\"")
                        .getBytes(StandardCharsets.UTF_8);
        byte[] bytes = Arrays.copyOf(prefix, prefix.length + 4);
        bytes[prefix.length] = (byte) 0xc3;
        bytes[prefix.length + 1] = (byte) 0x28;
        bytes[prefix.length + 2] = '"';
        bytes[prefix.length + 3] = '}';
        fails(
                new Settings("invalid-utf8"),
                List.of(
                        JSON.createObjectNode()
                                .put("bytes", Base64.getEncoder().encodeToString(bytes))),
                "invalid UTF-8 response");
    }

    @Test
    void validatesGzipIntegrityAndContentTypeBeforeCommittingTheSelectedPrefix() throws Exception {
        for (String mode : List.of("bad_gzip", "truncated_gzip"))
            fails(
                    new Settings(mode),
                    List.of(step("{}").put("mode", mode)),
                    mode.equals("bad_gzip") ? "invalid gzip response" : "HTTPS I/O failure");
        fails(
                new Settings("bad-mime"),
                List.of(step("{}").put("mime", "text/html")),
                "unexpected HTTPS response media type");
    }

    @Test
    void honorsFiniteRetryAfterSecondsAndHttpDatesWithoutLeakingErrorBodies() throws Exception {
        for (boolean date : List.of(false, true)) {
            Settings s = new Settings("retry-" + date);
            s.retries = 1;
            ObjectNode limited = step("{}").put("status", 429);
            if (date) limited.put("retry_after_date_seconds", 3);
            else limited.put("Retry-After", "1");
            program(s.name, List.of(limited, step(NATIVE)));
            success(run(s));
            consumed(s.name, 2);
            delayAtLeast(s.name, date ? 1500 : 900);
            assertRows(s.name, List.of(expected(NATIVE)));
        }
        Settings bounded = new Settings("retry-bounded");
        bounded.retries = 1;
        bounded.delay = 250;
        fails(
                bounded,
                List.of(step("{}").put("status", 429).put("Retry-After", "1")),
                "server retry delay exceeds max_retry_delay_ms");
        Settings exhausted = new Settings("retry-exhausted");
        exhausted.retries = 1;
        fails(
                exhausted,
                List.of(step("{}").put("status", 503), step("{}").put("status", 503)),
                "after 2 attempts");
        fails(new Settings("public402"), List.of(step("{}").put("status", 402)), "HTTP 402");
    }

    @Test
    void preservesTlsTrustHostnameAndRedirectBoundaries() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings name = new Settings("wrong-name");
        name.trust = wrongNameTrust;
        fails(name, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        Settings redirect = new Settings("redirect");
        redirect.pro = true;
        fails(
                redirect,
                List.of(step("{}").put("pro", true).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void stopsAContinuouslyTricklingBodyAtItsWholeOperationDeadline() throws Exception {
        Settings s = new Settings("trickle");
        s.request = 1500;
        s.operation = 1500;
        fails(s, List.of(step("{}").put("mode", "trickle")), "deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0));
        long end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(
                end - start < 10000, "a continuously readable body must not bypass its deadline");
    }

    @Test
    void cancelsAnIncompleteAggregateWithoutCommittingAnyPartialJson() throws Exception {
        Settings s = new Settings("cancel");
        program(s.name, List.of(step(NATIVE).put("mode", "partial")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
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
    void savesAnInFlightAggregateAndFetchesOnlyOneCurrentRecordAfterRestore() throws Exception {
        Settings s = new Settings("pending-savepoint");
        String id =
                saveBlocked(
                        s,
                        List.of(step("{\"version\":\"old-incomplete\"}").put("mode", "partial")));
        assertRows(s.name, List.of());
        String current = "{\"version\":\"current\",\"tvl\":[]}";
        program("pending-restored", List.of(step(current)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("pending-restored", 1);
        assertRows(s.name, List.of(expected(current)));
    }

    @Test
    void restoresATerminalSavepointWithoutRefetchingOrDuplicatingItsCommittedAggregate()
            throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/curve-terminal.conf";
        program(s.name, List.of(step(NATIVE)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, List.of(expected(NATIVE))));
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
            assertRows(s.name, List.of(expected(NATIVE)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesPackagedReaderAndCoordinatorStateCopiesScopeAndTerminalZeroTraffic()
            throws Exception {
        program("probe-publish", List.of(step(NATIVE)));
        success(engine.probe("publish"));
        consumed("probe-publish", 1);
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String document(String record) {
        return "{\"chainTvls\":{\"Plume Mainnet\":" + record + "}}";
    }

    private static ObjectNode step(String record) {
        return JSON.createObjectNode().put("response", document(record));
    }

    private static JsonNode expected(String record) throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("protocol", "curve-finance")
                        .put("chain", "Plume Mainnet");
        row.set("record", JSON.readTree(record));
        return row;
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
        return engine.executeJob(settings.file(), jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(CurvePeer.SECRET), "client secret leaked");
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
                                CurvePeer.PASSWORD,
                                "-keypass",
                                CurvePeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CurvePeer.PASSWORD.toCharArray());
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
     * Builds a complete source object so optional fields remain valid HOCON value substitutions.
     *
     * <p>The engine receives each synthetic credential through an argv variable rather than a
     * shell.
     */
    private static final class Settings {
        final String name;
        String trust = CurveIT.trust, config = "/curve.conf";
        boolean pro;
        int request = 60000,
                operation = 120000,
                retries = 0,
                bytes = 67108864,
                record = 16777216,
                delay = 120000;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        String[] variables() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_name", "Curve")
                            .put("result_table_name", "curve_rows")
                            .put("tls_trust_certificate", trust)
                            .put("connect_timeout_ms", 10000)
                            .put("request_timeout_ms", request)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", delay)
                            .put("max_response_bytes", bytes)
                            .put("max_record_bytes", record);
            if (pro) source.put("access_key", CurvePeer.SECRET);
            return new String[] {"api.output=" + name, "api.source=" + source};
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/curve-peer";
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
            container.withExtraHost(CurvePeer.HOST, "127.0.0.1");
            container.withExtraHost(CurvePeer.PRO, "127.0.0.1");
            container.withExtraHost("curve-trap.invalid", "127.0.0.1");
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
                stage(container, CurvePeer.class);
                stage(container, CurveRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Curve fixture", failure);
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
                    CurvePeer.class.getName(),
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
                    CurveRecoveryProbe.class.getName(),
                    trust,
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
            String path = "/tmp/seatunnel_mnt/curve-" + name;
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
