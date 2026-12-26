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
package org.apache.seatunnel.e2e.connector.convex;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.convex.ConvexRecoveryProbe;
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
 * Verifies native Convex snapshots and change feeds through the real Java 11 Zeta engine.
 *
 * <p>Independent fixtures verify multiplexed component selections, nanosecond cursors, tombstones
 * and checkpoint-safe transitions without contacting a customer deployment.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ConvexSourceIT extends TestSuiteBase {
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
        trust = identity("trusted", ConvexPeer.HOST);
        wrongTrust = identity("untrusted", ConvexPeer.HOST);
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

    private static final long WATERMARK = 9223372036854775700L;
    private static final String EXTRA =
            ",\"nullable\":null,\"unicode\":\"数据\",\"nested\":{\"list\":[false,null,[1,2]],\"integer\":{\"$integer\":\"/////////38=\"},\"bytes\":{\"$bytes\":\"AAH/\"},\"decimal\":123456789012345678.12345678900}";

    @Test
    void preservesNativeDocumentsComponentsAndNanosecondsAcrossSnapshotPages() throws Exception {
        Settings s = new Settings("snapshot-components");
        String a = document("", "items", "same-id", WATERMARK - 1, null, EXTRA);
        String b = document("audit", "items", "same-id", WATERMARK, null, "");
        String cursor = "opaque+/=cursor:数据";
        ObjectNode firstPage = snapshot(null, null, WATERMARK, cursor, true, a),
                secondPage = snapshot(WATERMARK, cursor, WATERMARK, null, false, b);
        for (ObjectNode page : List.of(firstPage, secondPage))
            ((ObjectNode) page.path("body").path("selection"))
                    .putObject("audit")
                    .put("_other", "excluded")
                    .putObject("items")
                    .put("_other", "included");
        program(s.name, List.of(schema(true), firstPage, secondPage));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected(a, "SNAPSHOT"), expected(b, "SNAPSHOT")));
    }

    @Test
    void switchesFromSnapshotToDeltasWithoutDroppingDeletesOrRoundingNanoseconds()
            throws Exception {
        Settings s = new Settings("snapshot-deltas");
        s.mode = "SNAPSHOT_AND_DELTAS";
        String first = document("", "items", "doc", WATERMARK - 1, null, EXTRA);
        String update = document("", "items", "doc", WATERMARK + 1, false, EXTRA);
        String delete = document("", "items", "doc", WATERMARK + 2, true, "");
        program(
                s.name,
                List.of(
                        schema(false),
                        snapshot(null, null, WATERMARK, null, false, first),
                        delta(WATERMARK, WATERMARK + 2, false, update, delete)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected(first, "SNAPSHOT"),
                        expected(update, "UPSERT"),
                        expected(delete, "DELETE")));
    }

    @Test
    void acceptsZeroWatermarksEmptySnapshotsAndEmptyFinalDeltaPages() throws Exception {
        Settings s = new Settings("zero-watermark");
        s.mode = "SNAPSHOT_AND_DELTAS";
        program(
                s.name,
                List.of(schema(false), snapshot(null, null, 0, null, false), delta(0, 0, false)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of());
        Settings direct = new Settings("zero-start");
        direct.mode = "SNAPSHOT_AND_DELTAS";
        direct.config = "/convex-source-start.conf";
        String row = document("", "items", "one", 1, false, "");
        program(direct.name, List.of(schema(false), delta(0, 1, false, row)));
        success(run(direct));
        consumed(direct.name, 2);
        assertRows(direct.name, List.of(expected(row, "UPSERT")));
    }

    @Test
    void finishesAnEmptyDiscoveryWithoutAnySnapshotOrDeltaRequest() throws Exception {
        Settings s = new Settings("no-tables");
        ObjectNode empty = get("/api/json_schemas", "{}");
        empty.putObject("query")
                .put("deltaSchema", "true")
                .put("format", "json")
                .put("byComponent", "true");
        program(s.name, List.of(empty));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of());
    }

    @Test
    void rejectsSnapshotDriftAndRepeatedOpaqueCursorsRatherThanRestartingOrLooping()
            throws Exception {
        String token = "same-token";
        fails(
                new Settings("snapshot-drift"),
                List.of(
                        schema(false),
                        snapshot(null, null, WATERMARK, token, true),
                        snapshot(WATERMARK, token, WATERMARK + 1, null, false)),
                "pinned snapshot");
        fails(
                new Settings("cursor-cycle"),
                List.of(
                        schema(false),
                        snapshot(null, null, WATERMARK, token, true),
                        snapshot(WATERMARK, token, WATERMARK, token, true)),
                "continuation repeated");
    }

    @Test
    void validatesEveryNativeRowBeforePublishingTheFirstChunk() throws Exception {
        String good = document("", "items", "good", 1, null, "");
        List<String> bad =
                List.of(
                        document("other", "items", "bad", 1, null, ""),
                        document("", "hidden", "bad", 1, null, ""),
                        document("", "items", "bad", WATERMARK + 1, null, ""),
                        document("", "items", "bad", 1, true, ""),
                        "{\"_component\":\"\",\"_table\":\"items\",\"_id\":3,\"_ts\":1}",
                        document("", "items", "bad", 1, null, "")
                                .replace("\"_ts\":1", "\"_ts\":1.0"));
        for (int i = 0; i < bad.size(); i++) {
            fails(
                    new Settings("bad-row-" + i),
                    List.of(
                            schema(false),
                            snapshot(null, null, WATERMARK, null, false, good, bad.get(i))),
                    "Convex");
        }
        fails(
                new Settings("duplicate-doc"),
                List.of(schema(false), snapshot(null, null, WATERMARK, null, false, good, good)),
                "duplicate document");
    }

    @Test
    void rejectsNonAdvancingExclusiveCursorsWrongDeletionTypesAndOutOfOrderChanges()
            throws Exception {
        for (int i = 0; i < 4; i++) {
            Settings s = new Settings("invalid-delta-" + i);
            s.mode = "SNAPSHOT_AND_DELTAS";
            List<ObjectNode> steps =
                    new ArrayList<>(List.of(schema(false), snapshot(null, null, 10, null, false)));
            if (i == 0) steps.add(delta(10, 10, true));
            if (i == 1) steps.add(delta(10, 12, false, document("", "items", "a", 10, false, "")));
            if (i == 2) steps.add(delta(10, 12, false, document("", "items", "a", 11, null, "")));
            if (i == 3)
                steps.add(
                        delta(
                                10,
                                12,
                                false,
                                document("", "items", "a", 12, false, ""),
                                document("", "items", "b", 11, false, "")));
            fails(s, steps, "Convex");
        }
    }

    @Test
    void rejectsOversizedPagesAndExhaustedPaginationWithoutSilentTruncation() throws Exception {
        Settings cap = new Settings("page-cap");
        cap.pages = 1;
        fails(cap, List.of(schema(false), snapshot(null, null, 0, "next", true)), "max_pages");
        String[] rows = new String[5001];
        for (int i = 0; i < rows.length; i++)
            rows[i] = document("", "items", "doc" + i, 0, null, "");
        fails(
                new Settings("row-cap"),
                List.of(schema(false), snapshot(null, null, 0, null, false, rows)),
                "oversized values");
    }

    @Test
    void rejectsMalformedDuplicateTrailingAndInvalidUtf8WithoutPublishingAPrefix()
            throws Exception {
        List<String> responses =
                List.of(
                        "{\"values\":[],\"values\":[],\"snapshot\":0,\"cursor\":null,\"hasMore\":false}",
                        "{\"values\":[],\"snapshot\":0,\"cursor\":null,\"hasMore\":false} {}",
                        "{\"values\":[");
        for (int i = 0; i < responses.size(); i++) {
            ObjectNode step =
                    snapshot(null, null, 0, null, false).put("response", responses.get(i));
            fails(new Settings("invalid-json-" + i), List.of(schema(false), step), "JSON");
        }
        ObjectNode utf8 =
                snapshot(null, null, 0, null, false)
                        .put(
                                "bytes",
                                Base64.getEncoder().encodeToString(new byte[] {(byte) 0xc3, 0x28}));
        fails(new Settings("invalid-utf8"), List.of(schema(false), utf8), "JSON");
    }

    @Test
    void retriesOnlyReadOperationsAndHonorsRetryAfterWithinOneDeadline() throws Exception {
        Settings s = new Settings("retry-read");
        s.attempts = 2;
        String row = document("", "items", "retry", 0, null, "");
        program(
                s.name,
                List.of(
                        schema(false).put("status", 429).put("Retry-After", "1"),
                        schema(false),
                        snapshot(null, null, 0, null, false, row)));
        success(run(s));
        consumed(s.name, 3);
        delayAtLeast(s.name, 900);
        assertRows(s.name, List.of(expected(row, "SNAPSHOT")));
        Settings denied = new Settings("no-retry-auth");
        denied.attempts = 2;
        fails(
                denied,
                List.of(
                        schema(false)
                                .put("status", 401)
                                .put("response", "private-provider-message")),
                "Convex");
    }

    @Test
    void validatesTlsAndNeverForwardsDeploymentKeysToRedirectTargets() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "Convex");
        selectIdentity("wrong-name");
        Settings name = new Settings("wrong-hostname");
        name.trust = wrongNameTrust;
        fails(name, List.of(), "Convex");
        selectIdentity("trusted");
        fails(
                new Settings("redirect"),
                List.of(schema(false).put("status", 302).put("mode", "redirect")),
                "Convex");
    }

    @Test
    void boundsDecodedResponsesAndSlowContinuousBodies() throws Exception {
        Settings s = new Settings("body-budget");
        s.bytes = 1024;
        String row =
                document(
                        "", "items", "large", 0, null, ",\"padding\":\"" + "x".repeat(2048) + "\"");
        fails(
                s,
                List.of(
                        schema(false),
                        snapshot(null, null, 0, null, false, row).put("mode", "gzip")),
                "Convex");
        Settings timeout = new Settings("overall-deadline");
        timeout.request = 1000;
        fails(timeout, List.of(schema(false).put("mode", "trickle")), "Convex");
    }

    @Test
    void restoresAPinnedSnapshotContinuationWithoutRepeatingCommittedRows() throws Exception {
        Settings s = new Settings("snapshot-savepoint");
        String a = document("", "items", "before", WATERMARK - 1, null, ""),
                b = document("", "items", "after", WATERMARK, null, "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                schema(false),
                                snapshot(null, null, WATERMARK, "next", true, a),
                                snapshot(WATERMARK, "next", WATERMARK, null, false, b)
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(expected(a, "SNAPSHOT")));
        program(
                "snapshot-restored",
                List.of(snapshot(WATERMARK, "next", WATERMARK, null, false, b)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("snapshot-restored", 1);
        assertRows(s.name, List.of(expected(a, "SNAPSHOT"), expected(b, "SNAPSHOT")));
    }

    @Test
    void restoresTheDeltaBoundaryAfterASnapshotWithoutSkippingOrDuplicatingChanges()
            throws Exception {
        Settings s = new Settings("delta-savepoint");
        s.mode = "SNAPSHOT_AND_DELTAS";
        String a = document("", "items", "before", WATERMARK, null, ""),
                b = document("", "items", "after", WATERMARK + 1, false, "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                schema(false),
                                snapshot(null, null, WATERMARK, null, false, a),
                                delta(WATERMARK, WATERMARK + 1, false, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected(a, "SNAPSHOT")));
        program("delta-restored", List.of(delta(WATERMARK, WATERMARK + 1, false, b)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("delta-restored", 1);
        assertRows(s.name, List.of(expected(a, "SNAPSHOT"), expected(b, "UPSERT")));
    }

    @Test
    void serializesThe32Of33BoundaryAndRejectsChangedSnapshotReplays() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; i++)
            rows.add(
                    document(
                            "",
                            "items",
                            "doc" + i,
                            i,
                            null,
                            ",\"marker\":\"synthetic-response-record\""));
        for (String mode :
                List.of("resume", "changed-prefix", "changed-suffix", "changed-watermark")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.startsWith("changed-") && !mode.equals("changed-watermark")) {
                int i = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(i, replay.get(i).replace("synthetic-response-record", "changed"));
            }
            String name = "probe-" + mode;
            program(
                    name,
                    List.of(
                            schema(false),
                            snapshot(
                                    null,
                                    null,
                                    WATERMARK,
                                    null,
                                    false,
                                    rows.toArray(new String[0])),
                            snapshot(
                                    WATERMARK,
                                    null,
                                    mode.equals("changed-watermark") ? WATERMARK + 1 : WATERMARK,
                                    null,
                                    false,
                                    replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 3);
        }
        for (String mode :
                List.of("delta-resume", "delta-changed-prefix", "delta-changed-suffix")) {
            List<String> changes = new ArrayList<>();
            for (int i = 0; i < 33; i++)
                changes.add(
                        document(
                                "",
                                "items",
                                "doc" + i,
                                i + 1,
                                i % 2 == 1,
                                ",\"marker\":\"synthetic-response-record\""));
            List<String> replay = new ArrayList<>(changes);
            if (!mode.endsWith("resume")) {
                int at = mode.endsWith("prefix") ? 0 : 32;
                replay.set(at, replay.get(at).replace("synthetic-response-record", "changed"));
            }
            String name = "probe-" + mode;
            program(
                    name,
                    List.of(
                            schema(false),
                            delta(0, 33, false, changes.toArray(new String[0])),
                            delta(0, 33, false, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 3);
        }
        // Each catch-up consumes the full two-page budget. The empty final page must delay
        // polling without ending the stream. Restore resumes after the tombstone at cursor 2.
        String marker = ",\"marker\":\"synthetic-response-record\"";
        String stream = "probe-streaming";
        program(
                stream,
                List.of(
                        schema(false),
                        delta(0, 1, true, document("", "items", "doc0", 1, false, marker)),
                        delta(1, 1, false),
                        delta(1, 2, true, document("", "items", "doc1", 2, true, marker)),
                        delta(2, 2, false),
                        delta(2, 3, false, document("", "items", "doc2", 3, false, marker))));
        success(engine.probe("streaming"));
        consumed(stream, 6);
        List<String> times = engine.lines(stream + ".times");
        assertTrue(
                Long.parseLong(times.get(3)) - Long.parseLong(times.get(2)) >= 500,
                times.toString());
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    @Test
    void restoresATerminalSourceWithoutAuthenticatedTrafficOrDuplicateCommittedRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint");
        String row = document("", "items", "terminal", WATERMARK, null, EXTRA);
        List<JsonNode> wanted = List.of(expected(row, "SNAPSHOT"));
        program(s.name, List.of(schema(false), snapshot(null, null, WATERMARK, null, false, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/convex-source-terminal.conf", id, s.variables()));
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
                        () -> engine.restoreJob("/convex-source-terminal.conf", id, s.variables()));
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
    void cancelsAnIncompleteRequestWithoutPublishingAnyPartialNativeDocument() throws Exception {
        Settings s = new Settings("cancel");
        String row = document("", "items", "never-published", WATERMARK, null, EXTRA);
        program(
                s.name,
                List.of(
                        schema(false),
                        snapshot(null, null, WATERMARK, null, false, row).put("mode", "partial")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            consumed(s.name, 2);
            assertRows(s.name, List.of());
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    private static String document(
            String component, String table, String id, long ts, Boolean deleted, String extra) {
        return "{\"_component\":\""
                + component
                + "\",\"_table\":\""
                + table
                + "\",\"_id\":\""
                + id
                + "\",\"_ts\":"
                + ts
                + (deleted == null ? "" : ",\"_deleted\":" + deleted)
                + (Boolean.TRUE.equals(deleted) ? "" : ",\"_creationTime\":1710000000000.5")
                + extra
                + "}";
    }

    private static JsonNode expected(String body, String operation) throws IOException {
        JsonNode nativeRow = JSON.readTree(body);
        ObjectNode row =
                JSON.createObjectNode()
                        .put("component", nativeRow.path("_component").asText())
                        .put("table_name", nativeRow.path("_table").asText())
                        .put("document_id", nativeRow.path("_id").asText())
                        .put("change_timestamp_ns", nativeRow.path("_ts").longValue())
                        .put("operation", operation);
        row.set("payload", nativeRow);
        return row;
    }

    private static ObjectNode get(String path, String response) {
        return JSON.createObjectNode().put("path", path).put("response", response);
    }

    private static ObjectNode schema(boolean components) {
        ObjectNode step =
                get(
                        "/api/json_schemas",
                        components
                                ? "{\"\":{\"items\":{}},\"audit\":{\"items\":{}}}"
                                : "{\"\":{\"items\":{}}}");
        step.putObject("query")
                .put("deltaSchema", "true")
                .put("format", "json")
                .put("byComponent", "true");
        // Whether audit is selected comes from the discovery fixture, not production helpers.
        return step;
    }

    private static ObjectNode request(String path, Long timestamp, String cursor) {
        ObjectNode body = JSON.createObjectNode().put("format", "json");
        ObjectNode selection = body.putObject("selection").put("_other", "excluded");
        selection
                .putObject("")
                .put("_other", "excluded")
                .putObject("items")
                .put("_other", "included");
        if (timestamp != null)
            body.put(path.equals("/api/list_snapshot") ? "snapshot" : "cursor", timestamp);
        if (cursor != null) body.put("cursor", cursor);
        ObjectNode step = get(path, "").put("method", "POST");
        step.set("body", body);
        return step;
    }

    private static ObjectNode snapshot(
            Long pinned,
            String previous,
            long watermark,
            String next,
            boolean more,
            String... rows) {
        ObjectNode step = request("/api/list_snapshot", pinned, previous);
        step.put(
                "response",
                "{\"snapshot\":"
                        + watermark
                        + ",\"cursor\":"
                        + (next == null ? "null" : JSON.getNodeFactory().textNode(next).toString())
                        + ",\"hasMore\":"
                        + more
                        + ",\"values\":["
                        + String.join(",", rows)
                        + "]}");
        return step;
    }

    private static ObjectNode delta(long previous, long next, boolean more, String... rows) {
        return request("/api/document_deltas", previous, null)
                .put(
                        "response",
                        "{\"cursor\":"
                                + next
                                + ",\"hasMore\":"
                                + more
                                + ",\"values\":["
                                + String.join(",", rows)
                                + "]}");
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        // Allow for both observation waits and the savepoint command while the response is held.
        s.request = 120000;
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
            assertTrue(parsed.isObject() && parsed.size() == 6, line);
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
        assertFalse(output.contains(ConvexPeer.SECRET), "client secret leaked");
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
                                ConvexPeer.PASSWORD,
                                "-keypass",
                                ConvexPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, ConvexPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/convex-peer/" + name + ".pem";
    }

    /**
     * Supplies literal provider origins and bounded source options to the real engine.
     *
     * <p>Variables are passed as separate arguments, keeping synthetic credentials out of shell
     * text.
     */
    private static final class Settings {
        final String name;
        String trust = ConvexSourceIT.trust, mode = "SNAPSHOT";
        String config = "/convex-source.conf";
        int request = 60000, attempts = 1, bytes = 8388608, pages = 4096;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.mode=" + mode,
                "api.token=" + ConvexPeer.SECRET,
                "api.certificate=" + trust,
                "api.deadline=" + request,
                "api.attempts=" + attempts,
                "api.bytes=" + bytes,
                "api.pages=" + pages
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/convex-peer";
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
            container.withExtraHost(ConvexPeer.HOST, "127.0.0.1");
            container.withExtraHost("convex-trap.invalid", "127.0.0.1");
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
                stage(container, ConvexPeer.class);
                stage(container, ConvexRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Convex fixture", failure);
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
                    ConvexPeer.class.getName(),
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
                    ConvexRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/convex-" + name;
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
