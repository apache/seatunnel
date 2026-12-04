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
package org.apache.seatunnel.e2e.connector.dixa;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dixa.DixaRecoveryProbe;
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

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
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
import java.time.Instant;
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
 * Verifies native Dixa conversation exports through the real Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures assert exact millisecond windows, request budgets and checkpoint
 * recovery.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DixaIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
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
        trust = identity("trusted", DixaPeer.HOST);
        wrongTrust = identity("untrusted", DixaPeer.HOST);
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

    private static final long DAY = 86_400_000L;
    private static final long TIME = Instant.parse("2024-02-28T00:00:00Z").toEpochMilli();
    private static final String EXTRA =
            ",\"status\":\"open\",\"nullable\":null,\"subject\":\"資料 🚀\",\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":1234567890123456789012345.1234500";

    @Test
    void preservesExactAdjacentLeapDayWindowsAndBothNativeBoundaryConventions() throws Exception {
        Settings s = new Settings("leap-day");
        s.startText = "2024-02-28";
        s.endText = "2024-03-01";
        long next = TIME + DAY, end = TIME + 2 * DAY;
        String a = record(Long.MAX_VALUE, TIME, EXTRA);
        String b = record(2, next - 1, "");
        String c = "{\"id\":0,\"updated_at\":" + next + ".00,\"subject\":\"lower edge\"}";
        String d = record(4, end - 1, "");
        program(
                s.name,
                List.of(
                        window(TIME, next, record(101, TIME - 1, ""), a, b, c),
                        window(next, end, b, c, d, record(102, end, ""))));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected(a), expected(b), expected(c), expected(d)));

        Settings strict = new Settings("exclusive-leap-day");
        strict.startText = s.startText;
        strict.endText = s.endText;
        program(strict.name, List.of(window(TIME, next, a, b), window(next, end, c, d)));
        success(run(strict));
        consumed(strict.name, 2);
        assertRows(strict.name, List.of(expected(a), expected(b), expected(c), expected(d)));
    }

    @Test
    void limitsTheActualWireSpanToThirtyOneDaysAndReadsTheFinalMillisecond() throws Exception {
        Settings s = new Settings("native-cap");
        s.days = 31;
        s.to = TIME + 31 * DAY;
        long cutoff = s.to - 1;
        String last = record(1, cutoff, EXTRA);
        program(s.name, List.of(window(TIME, cutoff), window(cutoff, s.to, last)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected(last)));
    }

    @Test
    void acceptsOffsetInstantsWithoutDroppingMillisecondsAndFinishesEmptyBoundsLocally()
            throws Exception {
        Settings s = new Settings("offset");
        s.from = TIME + 17;
        s.to = TIME + 20;
        s.startText = "2024-02-28T02:30:00.017+02:30";
        s.endText = "2024-02-27T19:00:00.020-05:00";
        String value = record(1, s.from, EXTRA);
        program(s.name, List.of(window(s.from, s.to, value)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(value)));

        Settings zero = new Settings("empty-bounds");
        zero.to = zero.from;
        program(zero.name, List.of());
        success(run(zero));
        consumed(zero.name, 0);
        assertRows(zero.name, List.of());
    }

    @Test
    void halvesOversizedWindowsAndPreservesTheirExactComplementaryBoundaries() throws Exception {
        for (String mode : List.of("413", "records", "wire", "decoded")) {
            Settings s = new Settings("split-" + mode);
            ObjectNode oversized = window(TIME, TIME + 4);
            if (mode.equals("413")) {
                oversized.put("status", 413);
            } else if (mode.equals("records")) {
                s.records = 1;
                oversized = window(TIME, TIME + 4, record(20, TIME, ""), record(21, TIME + 3, ""));
            } else {
                s.bytes = 1024;
                int framing = record(20, TIME, ",\"large\":\"\"").length() + 2;
                int padding = mode.equals("wire") ? 1020 - framing : 1500;
                String wide = record(20, TIME, ",\"large\":\"" + "x".repeat(padding) + "\"");
                oversized = window(TIME, TIME + 4, wide);
                oversized.put("mode", mode.equals("wire") ? "stored_gzip" : "gzip");
            }
            String left = record(1, TIME + 1, EXTRA), right = record(2, TIME + 2, "");
            program(
                    s.name,
                    List.of(
                            oversized,
                            window(TIME, TIME + 2, left),
                            window(TIME + 2, TIME + 4, right)));
            success(run(s));
            consumed(s.name, 3);
            assertRows(s.name, List.of(expected(left), expected(right)));
        }
    }

    @Test
    void failsOneMillisecondSaturationAndExhaustedWindowBudgetsWithoutPartialRows()
            throws Exception {
        Settings saturated = new Settings("single-millisecond");
        saturated.to = TIME + 1;
        saturated.records = 1;
        fails(
                saturated,
                List.of(window(TIME, TIME + 1, record(1, TIME, ""), record(2, TIME, ""))),
                "one-millisecond export window");
        Settings budget = new Settings("window-budget");
        budget.windows = 1;
        fails(budget, List.of(window(TIME, TIME + 4).put("status", 413)), "max_windows");
    }

    @Test
    void rejectsMissingNullFractionalAndNonNumericCursorsBeforeAnyWindowRowsEscape()
            throws Exception {
        List<String> invalid =
                List.of(
                        "{\"id\":9,\"created_at\":" + TIME + "}",
                        "{\"id\":9,\"updated_at\":null}",
                        "{\"id\":9,\"updated_at\":" + TIME + ".001}",
                        "{\"id\":9,\"updated_at\":\"" + TIME + "\"}",
                        "{\"id\":9,\"updated_at\":9223372036854775808}");
        for (String bad : invalid) {
            Settings s = new Settings("cursor-" + jobId());
            fails(
                    s,
                    List.of(window(TIME, TIME + 4, record(1, TIME, EXTRA), bad)),
                    "exact updated_at millisecond");
        }
    }

    @Test
    void rejectsInvalidIdentitiesAndTimestampsOutsideTheNativeWireInterval() throws Exception {
        for (String id : List.of("null", "-1", "\"1\"", "1.5", "9223372036854775808")) {
            Settings s = new Settings("id-" + jobId());
            fails(
                    s,
                    List.of(
                            window(
                                    TIME,
                                    TIME + 4,
                                    "{\"id\":" + id + ",\"updated_at\":" + TIME + "}")),
                    "invalid numeric conversation id");
        }
        Settings duplicate = new Settings("duplicate");
        fails(
                duplicate,
                List.of(window(TIME, TIME + 4, record(1, TIME, ""), record(1, TIME + 1, ""))),
                "duplicate conversation id");
        Settings outside = new Settings("outside");
        fails(
                outside,
                List.of(window(TIME, TIME + 4, record(1, TIME - 2, ""))),
                "outside the requested wire interval");
    }

    @Test
    void requiresOneCompleteStrictUtf8JsonArrayBeforePublishing() throws Exception {
        String row = record(1, TIME, EXTRA);
        Map<String, String> invalid =
                Map.of(
                        "{\"data\":[]}",
                        "expected a native JSON conversation array",
                        "[" + row + "] []",
                        "trailing JSON after conversation export array",
                        "[" + row + ",]",
                        "invalid JSON response",
                        "[" + row,
                        "invalid JSON response",
                        "[{\"id\":1,\"id\":2,\"updated_at\":" + TIME + "}]",
                        "invalid JSON response");
        for (Map.Entry<String, String> bad : invalid.entrySet()) {
            Settings s = new Settings("json-" + jobId());
            fails(s, List.of(raw(TIME, TIME + 4, bad.getKey())), bad.getValue());
        }
        Settings utf = new Settings("utf8");
        fails(
                utf,
                List.of(
                        raw(TIME, TIME + 4, "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '[', '"', (byte) 0xc3, '(', '"', ']'
                                                        }))),
                "invalid UTF-8 response");
    }

    @Test
    void validatesCompressionIntegrityWireTailAndContentType() throws Exception {
        String row = record(1, TIME, EXTRA);
        Settings valid = new Settings("gzip");
        program(valid.name, List.of(window(TIME, TIME + 4, row).put("mode", "gzip")));
        success(run(valid));
        consumed(valid.name, 1);
        assertRows(valid.name, List.of(expected(row)));
        for (String kind : List.of("bad_gzip", "truncated_gzip", "gzip_tail")) {
            Settings s = new Settings(kind);
            String reason =
                    kind.equals("bad_gzip")
                            ? "invalid gzip response"
                            : kind.equals("gzip_tail")
                                    ? "unexpected bytes after gzip response"
                                    : "HTTPS";
            fails(s, List.of(window(TIME, TIME + 4, row).put("mode", kind)), reason);
        }
        Settings mime = new Settings("mime");
        fails(mime, List.of(window(TIME, TIME + 4, row).put("mime", "text/html")), "media type");
    }

    @Test
    void retriesTheSameWindowWithNativeRateHintsAndPacesIndependentWindows() throws Exception {
        Settings s = new Settings("rate");
        s.retries = 1;
        String row = record(1, TIME, EXTRA);
        program(
                s.name,
                List.of(
                        window(TIME, TIME + 4).put("status", 429).put("Retry-After", "1"),
                        window(TIME, TIME + 4, row)));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 900);
        assertRows(s.name, List.of(expected(row)));

        Settings dateHint = new Settings("rate-date");
        dateHint.retries = 1;
        program(
                dateHint.name,
                List.of(
                        window(TIME, TIME + 4)
                                .put("status", 503)
                                .put("retry_after_date_seconds", 3),
                        window(TIME, TIME + 4, row)));
        success(run(dateHint));
        consumed(dateHint.name, 2);
        delayAtLeast(dateHint.name, 1500);
        assertRows(dateHint.name, List.of(expected(row)));

        Settings exhausted = new Settings("retry-exhausted");
        exhausted.retries = 1;
        fails(
                exhausted,
                List.of(
                        window(TIME, TIME + 4).put("status", 500),
                        window(TIME, TIME + 4).put("status", 500)),
                "after 2 attempts");

        Settings pacing = new Settings("pacing");
        pacing.interval = 650;
        pacing.to = TIME + DAY + 1;
        program(pacing.name, List.of(window(TIME, TIME + DAY), window(TIME + DAY, pacing.to)));
        success(run(pacing));
        consumed(pacing.name, 2);
        delayAtLeast(pacing.name, 500);

        Settings bounded = new Settings("bounded-rate");
        bounded.retries = 1;
        bounded.delay = 250;
        fails(bounded, List.of(window(TIME, TIME + 4).put("status", 429)), "max_retry_delay_ms");
    }

    @Test
    void rejectsPermissionFailuresRedirectsAndBothCertificateFailuresWithoutForwardingBearer()
            throws Exception {
        for (int status : List.of(401, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(raw(TIME, TIME + 4, "private-provider-message").put("status", status)),
                    "HTTP " + status);
        }
        Settings redirect = new Settings("redirect");
        fails(
                redirect,
                List.of(window(TIME, TIME + 4).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
        Settings ca = new Settings("wrong-ca");
        ca.trust = wrongTrust;
        fails(ca, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings host = new Settings("wrong-host");
        host.trust = wrongNameTrust;
        fails(host, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
    }

    @Test
    void boundsTrickleReadsAndCancelsAnIncompleteArrayWithoutPublishingRows() throws Exception {
        Settings deadline = new Settings("trickle");
        deadline.request = 1500;
        deadline.operation = 1500;
        fails(
                deadline,
                List.of(raw(TIME, TIME + 4, "[").put("mode", "trickle")),
                "deadline exceeded");

        Settings cancel = new Settings("cancel");
        program(
                cancel.name,
                List.of(window(TIME, TIME + 4, record(1, TIME, EXTRA)).put("mode", "partial")));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> engine.executeJob(cancel, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancel.name + ".started"));
            success(engine.cancelJob(id));
            running.get(15, TimeUnit.SECONDS);
            consumed(cancel.name, 1);
            assertRows(cancel.name, List.of());
        } finally {
            engine.touch(cancel.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresAnOrdinaryNextWindowWithoutRepeatingTheCommittedPrefix() throws Exception {
        Settings s = new Settings("window-savepoint");
        s.to = TIME + DAY + 2;
        String first = record(1, TIME, EXTRA), next = record(2, TIME + DAY, "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                window(TIME, TIME + DAY, first),
                                window(TIME + DAY, s.to).put("mode", "partial")));
        assertRows(s.name, List.of(expected(first)));
        program("resume-window", List.of(window(TIME + DAY, s.to, next)));
        success(engine.restoreJob(s, id));
        consumed("resume-window", 1);
        assertRows(s.name, List.of(expected(first), expected(next)));
    }

    @Test
    void restoresThePendingAdaptiveSiblingWithoutRepeatingTheRejectedParentOrCommittedChild()
            throws Exception {
        Settings s = new Settings("split-savepoint");
        String left = record(1, TIME, EXTRA);
        String innerRight = record(2, TIME + 1, "");
        String outerRight = record(3, TIME + 2, "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                window(TIME, TIME + 4).put("status", 413),
                                window(TIME, TIME + 2).put("status", 413),
                                window(TIME, TIME + 1, left),
                                window(TIME + 1, TIME + 2).put("mode", "partial")));
        assertRows(s.name, List.of(expected(left)));
        program(
                "resume-right",
                List.of(
                        window(TIME + 1, TIME + 2, innerRight),
                        window(TIME + 2, TIME + 4, outerRight)));
        success(engine.restoreJob(s, id));
        consumed("resume-right", 2);
        assertRows(s.name, List.of(expected(left), expected(innerRight), expected(outerRight)));
    }

    @Test
    void restoresATerminalSavepointWithoutAnotherExportRequest() throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/dixa-terminal.conf";
        String row = record(1, TIME, EXTRA);
        program(s.name, List.of(window(TIME, TIME + 4, row)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> engine.executeJob(s, id));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, List.of(expected(row))));
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        program("terminal-restore", List.of());
        Future<Container.ExecResult> resumed = tasks.submit(() -> engine.restoreJob(s, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
            consumed("terminal-restore", 0);
            assertRows(s.name, List.of(expected(row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesPackagedExactRowReplayRawEdgeFingerprintAndFrozenConfiguration() throws Exception {
        for (String mode :
                List.of("resume", "changed-prefix", "changed-edge", "oversized", "zero")) {
            List<ObjectNode> script = new ArrayList<>();
            if (!mode.equals("zero")) {
                String[] rows = new String[34];
                rows[0] = record(900, TIME - 1, ",\"edge\":true");
                for (int i = 1; i < rows.length; i++)
                    rows[i] = record(i, TIME, ",\"marker\":\"synthetic-conversation\"");
                script.add(window(TIME, TIME + 4, rows));
                if (mode.equals("oversized")) {
                    script.add(window(TIME, TIME + 4).put("status", 413));
                } else {
                    if (mode.equals("changed-prefix"))
                        rows[1] = record(1, TIME, ",\"marker\":\"changed\"");
                    if (mode.equals("changed-edge"))
                        rows[0] = record(900, TIME - 1, ",\"edge\":false");
                    script.add(window(TIME, TIME + 4, rows));
                }
            }
            program("probe-" + mode, script);
            success(engine.probe(mode));
            consumed("probe-" + mode, script.size());
        }
    }

    private static String record(long id, long updated, String extra) {
        return "{\"id\":" + id + ",\"updated_at\":" + updated + extra + "}";
    }

    private static ObjectNode raw(long from, long to, String response) {
        ObjectNode step =
                JSON.createObjectNode()
                        .put("path", "/v1/conversation_export")
                        .put("response", response);
        step.putObject("query")
                .put("updated_after", Long.toString(from - 1))
                .put("updated_before", Long.toString(to));
        return step;
    }

    private static ObjectNode window(long from, long to, String... rows) {
        return raw(from, to, "[" + String.join(",", rows) + "]");
    }

    private static JsonNode expected(String body) throws IOException {
        JsonNode raw = JSON.readTree(body);
        ObjectNode output =
                JSON.createObjectNode()
                        .put("id", raw.path("id").bigIntegerValue())
                        .put(
                                "updated_at",
                                BigInteger.valueOf(
                                        raw.path("updated_at").decimalValue().longValueExact()));
        output.set("record", raw);
        return output;
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> engine.executeJob(s, id));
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
        return engine.executeJob(settings, jobId());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DixaPeer.SECRET), "client secret leaked");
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
                                DixaPeer.PASSWORD,
                                "-keypass",
                                DixaPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DixaPeer.PASSWORD.toCharArray());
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
     * Supplies frozen time range and limits to the owned engine.
     *
     * <p>Synthetic bearer and certificate values are argv arguments rather than shell text.
     */
    private static final class Settings {
        final String name;
        String trust = DixaIT.trust, config = "/dixa.conf";
        String startText, endText;
        long from = TIME, to = TIME + 4;
        int days = 1, bytes = 16777216, records = 100000, windows = 10000, interval;
        int request = 60000, operation = 120000, retries, delay = 60000;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        ObjectNode sourceConfig() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_name", "Dixa")
                            .put("plugin_output", "dixa_rows")
                            .put("parallelism", 1)
                            .put("token", DixaPeer.SECRET)
                            .put("tls_trust_certificate", trust)
                            .put(
                                    "start_date",
                                    startText == null
                                            ? Instant.ofEpochMilli(from).toString()
                                            : startText)
                            .put(
                                    "end_date",
                                    endText == null ? Instant.ofEpochMilli(to).toString() : endText)
                            .put("batch_size", days)
                            .put("max_response_bytes", bytes)
                            .put("max_records_per_window", records)
                            .put("max_windows", windows)
                            .put("min_request_interval_ms", interval)
                            .put("connect_timeout_ms", 10000)
                            .put("request_timeout_ms", request)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", delay);
            return source;
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/dixa-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        /**
         * Passes entry-point variables as argv rather than a logged shell command.
         *
         * <p>This preserves synthetic bearer material and timestamp options without shell
         * expansion.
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
            container.withExtraHost(DixaPeer.HOST, "127.0.0.1");
            container.withExtraHost("dixa-trap.invalid", "127.0.0.1");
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
                stage(container, DixaPeer.class);
                stage(container, DixaRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Dixa fixture", failure);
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
                    DixaPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult executeJob(Settings settings, String jobId)
                throws IOException, InterruptedException {
            return runJob(settings, jobId, false);
        }

        private Container.ExecResult restoreJob(Settings settings, String jobId)
                throws IOException, InterruptedException {
            return runJob(settings, jobId, true);
        }

        private Container.ExecResult runJob(Settings settings, String jobId, boolean restore)
                throws IOException, InterruptedException {
            Path template = ContainerUtil.getResourcesFile(settings.file()).toPath();
            String configText =
                    Files.readString(template)
                            .replace("${api.source}", settings.sourceConfig().toString());
            // Jar discovery reads the config from the test resources before SeaTunnel applies CLI
            // variables.
            Path config = Files.createTempFile(template.getParent(), "dixa-", ".conf");
            try {
                Files.writeString(config, configText);
                String file = "/" + config.getFileName();
                String output = "api.output=" + settings.name;
                return restore
                        ? super.restoreJob(file, jobId, output)
                        : super.executeJob(file, jobId, output);
            } finally {
                Files.deleteIfExists(config);
            }
        }

        private Container.ExecResult probe(String mode) throws Exception {
            File module =
                    Path.of(ContainerUtil.PROJECT_ROOT_PATH, getConnectorModulePath()).toFile();
            for (File jar :
                    ContainerUtil.getConnectorFiles(
                            module, Set.of("connector-http-dixa"), getConnectorNamePrefix())) {
                server.copyFileToContainer(
                        MountableFile.forHostPath(jar.getAbsolutePath()),
                        SEATUNNEL_HOME + "/connectors/" + jar.getName());
            }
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
                    DixaRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/dixa-" + name;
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
