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
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;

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
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises ordered native Convex writes, index setup and fenced overwrite through Zeta.
 *
 * <p>The scripted HTTPS peer asserts the provider's request contract separately from the connector.
 * Synthetic input rows include changes, exact binary values and repeated events.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ConvexSinkIT extends TestSuiteBase {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String IMPORT = "/api/streaming_import/";
    private static final String PRIMARY = "_fivetran_by_primary_key";
    private static final String SYNCED = "_fivetran_by_synced";
    private static final long EPOCH = 1700000000123L;
    private static final JsonNode LONG_MAX =
            JSON.createObjectNode().put("$integer", "/////////38=");
    private static final List<String> APPEND = List.of("seatunnelEventId");
    private static final List<String> DEDUP = List.of("meta.key", "id");
    @TempDir static Path directory;

    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsIsolatedEngineAndAuthenticatedPeer() throws Exception {
        certificate("trusted");
        certificate("untrusted");
        engine = new Engine(directory);
        engine.startUp();
        peer = tasks.submit(engine::peer);
        Awaitility.await().atMost(25, TimeUnit.SECONDS).until(() -> engine.exists("ready"));
    }

    @AfterEach
    void ensuresNoUnexpectedNativeRequests() throws Exception {
        if (active != null) {
            assertFalse(engine.exists(active + ".invalid"), active);
        }
    }

    @AfterAll
    void closesTheOwnedPeerAndEngine() throws Exception {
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
    void writesIdenticalAppendRowsAsDistinctDocumentsInOneFinalFlush() throws Exception {
        Job job = new Job("duplicate-append", "append");
        ObjectNode write =
                post(IMPORT + "apply_fivetran_operations", null, "").put("capture_body", true);
        execute(job, List.of(indexes(index(PRIMARY, APPEND, "done")), write));
        List<String> captured = engine.lines(job.name + ".bodies");
        assertEquals(1, captured.size());
        JsonNode records = JSON.readTree(captured.get(0));
        assertEquals(2, records.size());
        Set<UUID> identities = new HashSet<>();
        for (JsonNode operation : records) {
            ObjectNode row = (ObjectNode) operation.get("row");
            identities.add(UUID.fromString(row.remove("seatunnelEventId").textValue()));
            assertEquals(record("Upsert", simple(null, null)), operation);
        }
        assertEquals(2, identities.size());
    }

    @Test
    void sendsTheSameNativeIdentityAcrossIndependentReplaysOfAStableEvent() throws Exception {
        ObjectNode expected = simple(eventId(null), null);
        for (int i = 0; i < 2; i++) {
            Job job = new Job("stable-event-" + i, "stable");
            execute(
                    job,
                    List.of(indexes(index(PRIMARY, APPEND, "done")), write(expected, expected)));
        }
    }

    @Test
    void validatesCompositeKeysAndFlushesTypedUpsertsAndKeyOnlyDeleteInInputOrder()
            throws Exception {
        Job job = new Job("composite-cdc", "dedup");
        job.batch = 2;
        ObjectNode first = typed(false);
        ObjectNode second = typed(true);
        ObjectNode deleted = object();
        deleted.set("id", LONG_MAX);
        deleted.putObject("meta").put("key", "租户");
        execute(
                job,
                List.of(
                        indexes(index(PRIMARY, DEDUP, "done")),
                        write(first, second),
                        operations(record("HardDelete", deleted))));
    }

    @Test
    void rejectsBeforeImagesAndNullCompositeKeysBeforeAnyMutation() throws Exception {
        Job before = new Job("before-image", "append");
        before.kind = "UPDATE_BEFORE";
        fails(before, List.of(), "row kind requires");
        fails(new Job("null-composite", "null-key"), List.of(), "primary-key field is missing");
    }

    @Test
    void createsOnlyMissingIndexesAndWaitsForTheirReadBack() throws Exception {
        Job job = new Job("index-backfill", "stable");
        execute(
                job,
                List.of(
                        indexes(),
                        create(indexDefinition(PRIMARY, APPEND)),
                        indexes(index(PRIMARY, APPEND, "backfilling")),
                        indexes(index(PRIMARY, APPEND, "done")),
                        write(simple(eventId(null), null), simple(eventId(null), null))));
    }

    @Test
    void refusesWrongOrDuplicatedIndexDefinitionsWithoutReplacingThem() throws Exception {
        Job wrong = new Job("wrong-index-order", "dedup");
        fails(
                wrong,
                List.of(indexes(index(PRIMARY, List.of("id", "meta.key"), "done"))),
                "incompatible definition");
        Job duplicate = new Job("duplicate-index", "stable");
        fails(
                duplicate,
                List.of(
                        indexes(
                                index(PRIMARY, APPEND, "done"),
                                index(PRIMARY, APPEND, "backfilling"))),
                "multiple versions");
    }

    @Test
    void requiresReadAndWritePermissionsAndRespectsIndexManagementOptOut() throws Exception {
        Job denied = new Job("sink-access-denied", "stable");
        fails(
                denied,
                List.of(indexes().put("status", 403).put("response", "private-provider-message")),
                "access denied");
        Job createDenied = new Job("index-create-denied", "stable");
        fails(
                createDenied,
                List.of(indexes(), create(indexDefinition(PRIMARY, APPEND)).put("status", 403)),
                "access denied");
        Job disabled = new Job("index-creation-disabled", "stable");
        disabled.manage = false;
        fails(disabled, List.of(indexes()), "required native index is missing");
    }

    @Test
    void doesNotReplayAPotentiallyAppliedBatchAfterRetryAfterZeroOrConnectionLoss()
            throws Exception {
        for (int i = 0; i < 3; i++) {
            Job job = new Job("uncertain-write-" + i, "stable");
            job.attempts = 6;
            ObjectNode row = simple(eventId(null), null);
            ObjectNode mutation = write(row, row);
            if (i == 0) {
                mutation.put("status", 503).put("Retry-After", "0");
            } else if (i == 1) {
                mutation.put("mode", "disconnect");
            } else {
                mutation.put("status", 429).put("Retry-After", "0");
            }
            fails(
                    job,
                    List.of(indexes(index(PRIMARY, APPEND, "done")), mutation),
                    "outcome may be partial or unknown");
        }
    }

    @Test
    void acceptsOnlyAnEmptyNativeWriteAcknowledgement() throws Exception {
        Job job = new Job("invalid-write-ack", "stable");
        ObjectNode row = simple(eventId(null), null);
        fails(
                job,
                List.of(
                        indexes(index(PRIMARY, APPEND, "done")),
                        write(row, row)
                                .put("response", "{\"error\":\"private-provider-message\"}")),
                "invalid mutation acknowledgement");
    }

    @Test
    void scansAPinnedGenerationAndPurgesOnlyBeforeTheExactCurrentTimestamp() throws Exception {
        Job job = new Job("generation-overwrite", "overwrite");
        ObjectNode row = simple(eventId(EPOCH), EPOCH);
        execute(
                job,
                List.of(
                        indexes(index(PRIMARY, APPEND, "done")),
                        snapshot(null, null, true, "next-old", managed(EPOCH - 1)),
                        snapshot(123L, "next-old", false, null, managed(EPOCH)),
                        create(indexDefinition(SYNCED, List.of("fivetran.synced"))),
                        readyGeneration(),
                        purge(),
                        write(row, row)));
    }

    @Test
    void rejectsUnmanagedAndNewerGenerationRowsBeforeAnyDestructiveCall() throws Exception {
        for (int i = 0; i < 3; i++) {
            Job job = new Job("unsafe-overwrite-" + i, "overwrite");
            ObjectNode row =
                    i == 0
                            ? object().put("_component", "").put("_table", "items")
                            : managed(EPOCH + 1);
            if (i == 2) {
                row.putObject("fivetran").put("synced", Long.toString(EPOCH - 1));
            }
            fails(
                    job,
                    List.of(readyGeneration(), snapshot(null, null, false, null, row)),
                    "unmanaged document or a newer generation");
        }
    }

    @Test
    void rejectsOverwriteSnapshotCursorCyclesAndPageBudgetExhaustion() throws Exception {
        Job cycle = new Job("overwrite-cursor-cycle", "overwrite");
        fails(
                cycle,
                List.of(
                        readyGeneration(),
                        snapshot(null, null, true, "cycle"),
                        snapshot(123L, "cycle", true, "cycle")),
                "target snapshot cursor did not advance");
        Job cap = new Job("overwrite-page-cap", "overwrite");
        cap.pages = 1;
        fails(
                cap,
                List.of(readyGeneration(), snapshot(null, null, true, "limit")),
                "overwrite validation page budget exhausted");
    }

    @Test
    void stopsAfterADeniedOrAmbiguousGenerationPurgeAndDoesNotSendTheNewRows() throws Exception {
        for (int status : List.of(403, 503)) {
            Job job = new Job("truncate-failure-" + status, "overwrite");
            job.attempts = 6;
            fails(
                    job,
                    List.of(
                            readyGeneration(),
                            snapshot(null, null, false, null, managed(EPOCH - 1)),
                            purge().put("status", status).put("Retry-After", "0")),
                    status == 403 ? "access denied" : "outcome may be partial or unknown");
        }
    }

    @Test
    void appliesAnExplicitEmptyOverwriteWithoutOpeningAnUnboundedClear() throws Exception {
        Job job = new Job("empty-overwrite", "empty");
        execute(
                job,
                List.of(
                        readyGeneration(),
                        snapshot(null, null, false, null, managed(EPOCH - 1)),
                        purge()));
    }

    @Test
    void restoresAnAcknowledgedOverwriteAtAnotherCheckpointWithoutRepeatingItsPurge()
            throws Exception {
        Job job = new Job("overwrite-savepoint", "overwrite");
        job.jobMode = "STREAMING";
        ObjectNode row = simple(eventId(EPOCH), EPOCH);
        List<ObjectNode> script =
                List.of(
                        readyGeneration(),
                        snapshot(null, null, false, null, managed(EPOCH - 1)),
                        purge(),
                        write(row, row));
        program(job.name, script);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(job.file(), id, job.variables()));
        try {
            Awaitility.await()
                    .atMost(50, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    assertEquals(
                                            script.size(),
                                            engine.lines(job.name + ".requests").size()));
            Awaitility.await().atMost(40, TimeUnit.SECONDS).until(() -> engine.checkpoints(id) > 0);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(job.name, script.size());
        program("overwrite-restored", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob(job.file(), id, job.variables()));
        try {
            Awaitility.await()
                    .atMost(40, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long initial = engine.checkpoints(id);
            Awaitility.await()
                    .atMost(40, TimeUnit.SECONDS)
                    .until(() -> engine.checkpoints(id) > initial);
            consumed("overwrite-restored", 0);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void enforcesMutationTimeoutAndDoesNotFollowRedirects() throws Exception {
        Job timeout = new Job("sink-http-timeout", "overwrite");
        timeout.deadline = 1000;
        fails(
                timeout,
                List.of(
                        readyGeneration(),
                        snapshot(null, null, false, null),
                        purge().put("delay_ms", 2500)),
                "outcome may be partial or unknown");
        Job redirect = new Job("sink-redirect", "stable");
        ObjectNode row = simple(eventId(null), null);
        fails(
                redirect,
                List.of(
                        indexes(index(PRIMARY, APPEND, "done")),
                        write(row, row).put("status", 302).put("mode", "redirect")),
                "mutation not acknowledged (HTTP 302)");
    }

    @Test
    void cancelsAnOutstandingPurgeBeforeAnyNewMutation() throws Exception {
        Job job = new Job("cancel-purge", "overwrite");
        // Both the setup and individual request budgets must outlast observation and cancellation.
        job.deadline = 90000;
        job.setup = 120000;
        List<ObjectNode> script =
                List.of(
                        readyGeneration(),
                        snapshot(null, null, false, null),
                        purge().put("mode", "hold"));
        program(job.name, script);
        String id = jobId();
        Future<Container.ExecResult> pending =
                tasks.submit(() -> engine.executeJob(job.file(), id, job.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> assertEquals(3, engine.lines(job.name + ".requests").size()));
            success(engine.cancelJob(id));
            pending.get(25, TimeUnit.SECONDS);
            assertEquals("CANCELED", engine.getJobStatus(id));
            consumed(job.name, 3);
        } finally {
            engine.touch(job.name + ".release");
            if (!pending.isDone()) {
                engine.cancelJob(id);
                pending.cancel(true);
            }
        }
    }

    @Test
    void restrictsTheWriterToOneSubtaskAndRejectsAnUntrustedCertificate() throws Exception {
        Job parallel = new Job("parallel-sink", "stable");
        parallel.parallelism = 2;
        fails(parallel, List.of(), "requires a single ordered writer");
        Job untrusted = new Job("untrusted-sink", "stable");
        untrusted.trust = "untrusted";
        fails(untrusted, List.of(), "TLS certificate or hostname validation failed");
    }

    private static ObjectNode readyGeneration() {
        return indexes(
                index(PRIMARY, APPEND, "done"), index(SYNCED, List.of("fivetran.synced"), "done"));
    }

    private static ObjectNode indexes(ObjectNode... indexes) {
        ObjectNode body =
                object().put("path", "_system/frontend/indexes:default").put("format", "json");
        body.putArray("args").addObject().put("tableName", "items").putNull("tableNamespace");
        ObjectNode response = object().put("status", "success");
        if (indexes.length == 0) {
            response.putNull("value");
        } else {
            ArrayNode array = response.putArray("value");
            for (ObjectNode index : indexes) {
                array.add(index);
            }
        }
        return post("/api/query", body, response.toString());
    }

    private static ObjectNode index(String name, List<String> keys, String state) {
        ObjectNode index = object().put("name", name).put("staged", false);
        ArrayNode fields = index.putArray("fields");
        keys.forEach(fields::add);
        fields.add("_creationTime");
        index.putObject("backfill").put("state", state);
        return index;
    }

    private static ObjectNode indexDefinition(String name, List<String> keys) {
        ObjectNode definition = object().put("indexDescriptor", name);
        ArrayNode fields = definition.putArray("fields");
        keys.forEach(fields::add);
        return definition;
    }

    private static ObjectNode create(ObjectNode index) {
        ObjectNode body = object();
        body.putObject("tableDefinition").put("tableName", "items").putArray("indexes").add(index);
        return post(IMPORT + "fivetran_create_table", body, "");
    }

    private static ObjectNode snapshot(
            Long watermark, String after, boolean hasMore, String cursor, ObjectNode... rows) {
        ObjectNode body = object().put("format", "json");
        body.putObject("selection")
                .put("_other", "excluded")
                .putObject("")
                .put("_other", "excluded")
                .putObject("items")
                .put("_other", "included");
        if (watermark != null) {
            body.put("snapshot", watermark).put("cursor", after);
        }
        ObjectNode response =
                object().put("snapshot", 123).put("hasMore", hasMore).put("cursor", cursor);
        ArrayNode values = response.putArray("values");
        for (ObjectNode row : rows) {
            values.add(row);
        }
        return post("/api/list_snapshot", body, response.toString());
    }

    private static ObjectNode managed(long generation) {
        ObjectNode record = object().put("_component", "").put("_table", "items");
        record.putObject("fivetran").put("synced", (double) generation);
        return record;
    }

    private static ObjectNode purge() {
        return post(
                IMPORT + "fivetran_truncate_table",
                object().put("tableName", "items")
                        .put("deleteBefore", "2023-11-14T22:13:20.123Z")
                        .put("deleteType", "HardDelete"),
                "");
    }

    private static ObjectNode post(String path, JsonNode body, String response) {
        ObjectNode step =
                object().put("method", "POST").put("path", path).put("response", response);
        if (body != null) {
            step.set("body", body);
        }
        return step;
    }

    private static ObjectNode write(ObjectNode first, ObjectNode second) {
        return operations(record("Upsert", first), record("Upsert", second));
    }

    private static ObjectNode operations(ObjectNode... records) {
        ArrayNode body = JSON.createArrayNode();
        for (ObjectNode record : records) {
            body.add(record);
        }
        return post(IMPORT + "apply_fivetran_operations", body, "");
    }

    private static ObjectNode record(String operation, ObjectNode row) {
        return object().put("table", "items").put("operation", operation).set("row", row);
    }

    private static ObjectNode simple(String eventId, Long generation) {
        ObjectNode row = object().put("label", "重复 café");
        row.set("id", LONG_MAX);
        if (eventId != null) {
            row.put("seatunnelEventId", eventId);
        }
        if (generation != null) {
            row.putObject("fivetran").put("synced", generation.doubleValue());
        }
        return row;
    }

    private static ObjectNode typed(boolean update) {
        ObjectNode row = object();
        row.set("id", LONG_MAX);
        ObjectNode meta = row.putObject("meta").put("key", "租户");
        meta.putObject("flags").put("valid", !update);
        ArrayNode values = meta.putArray("labels");
        if (update) {
            values.addObject().put("$integer", "//////////8=");
        } else {
            values.addObject().put("$integer", "AQAAAAAAAAA=");
            values.addObject().put("$integer", "AgAAAAAAAAA=");
        }
        row.put("amount", update ? "999999999999999999.999999999" : "123456789012345678.123456789");
        row.putObject("binary").put("$bytes", update ? "AA==" : "AP8=");
        row.put("day", update ? "2024-03-01" : "2024-02-29");
        if (update) {
            row.put("note", "替换");
        } else {
            row.putNull("note");
        }
        return row;
    }

    private static String eventId(Long generation) throws Exception {
        String material = (generation == null ? "" : generation + "\n") + LONG_MAX.toString();
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(
                        MessageDigest.getInstance("SHA-256")
                                .digest(material.getBytes(StandardCharsets.UTF_8)));
    }

    private static ObjectNode object() {
        return JSON.createObjectNode();
    }

    private void execute(Job job, List<ObjectNode> script) throws Exception {
        program(job.name, script);
        success(engine.executeJob(job.file(), jobId(), job.variables()));
        consumed(job.name, script.size());
    }

    private void fails(Job job, List<ObjectNode> script, String message) throws Exception {
        program(job.name, script);
        Container.ExecResult result = engine.executeJob(job.file(), jobId(), job.variables());
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(message), output);
        assertFalse(output.contains(ConvexPeer.SECRET), "credential leaked in a job error");
        assertFalse(output.contains("private-provider-message"), "provider error body leaked");
        consumed(job.name, script.size());
    }

    private void program(String name, List<ObjectNode> steps) throws Exception {
        active = name;
        Path script = directory.resolve(name + ".json");
        JSON.writeValue(script.toFile(), steps);
        engine.install(script, script.getFileName().toString());
        Path route = directory.resolve("active");
        Files.writeString(route, name);
        engine.install(route, "active");
    }

    private void consumed(String name, int count) throws Exception {
        assertFalse(engine.exists(name + ".invalid"), name + " request did not match");
        assertEquals(count, engine.lines(name + ".requests").size(), name);
    }

    private static void certificate(String name) throws Exception {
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
                                "CN=" + ConvexPeer.HOST,
                                "-ext",
                                "SAN=dns:" + ConvexPeer.HOST,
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
        KeyStore cert = KeyStore.getInstance("PKCS12");
        try (var input = Files.newInputStream(store)) {
            cert.load(input, ConvexPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(cert.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
    }

    private static String jobId() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    /**
     * Carries each real engine execution's source, mode, and bounded HTTPS options.
     *
     * <p>Only options present in the selected resource are passed to the CLI.
     */
    private static final class Job {
        final String name;
        final String resource;
        String kind = "INSERT";
        String trust = "trusted";
        String jobMode = "BATCH";
        int parallelism = 1;
        int deadline = 12000;
        int setup = 20000;
        int attempts = 1;
        int batch = 100;
        int pages = 4096;
        boolean manage = true;

        Job(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        String file() {
            return "/convex-sink-" + resource + ".conf";
        }

        String[] variables() {
            List<String> variables =
                    new ArrayList<>(
                            List.of(
                                    "api.job_mode=" + jobMode,
                                    "api.parallelism=" + parallelism,
                                    "api.token=" + ConvexPeer.SECRET,
                                    "api.certificate=" + Engine.HOME + "/" + trust + ".pem",
                                    "api.deadline=" + deadline,
                                    "api.attempts=" + attempts,
                                    "api.setup=" + setup,
                                    "api.manage=" + manage,
                                    "api.batch=" + batch));
            if (resource.equals("append")
                    || resource.equals("stable")
                    || resource.equals("overwrite")) {
                variables.add("api.kind=" + kind);
            }
            if (resource.equals("overwrite") || resource.equals("empty")) {
                variables.add("api.epoch=" + EPOCH);
                variables.add("api.pages=" + pages);
            }
            return variables.toArray(new String[0]);
        }
    }

    /**
     * Runs packaged Zeta and the same native HTTPS peer in a separate container.
     *
     * <p>The host alias and synthetic certificate are isolated from the Source test and system
     * trust.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String HOME = "/tmp/convex-sink-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        /**
         * Sends variables as argv and preserves the literal provider credential.
         *
         * <p>Reserved characters in the token are not interpreted by a shell.
         */
        @Override
        protected Container.ExecResult executeCommand(
                GenericContainer<?> container, List<String> command)
                throws IOException, InterruptedException {
            return container.execInContainer(command.toArray(new String[0]));
        }

        /**
         * Stages only the independent peer and required archives before container startup.
         *
         * <p>The HTTPS alias and certificate are limited to the owned container.
         */
        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            container.withExtraHost(ConvexPeer.HOST, "127.0.0.1");
            container.withExtraHost("convex-trap.invalid", "127.0.0.1");
            for (String file : List.of("trusted.p12", "trusted.pem", "untrusted.pem")) {
                container.withCopyFileToContainer(
                        MountableFile.forHostPath(fixtures.resolve(file)), HOME + "/" + file);
            }
            try {
                Path peerClass = Path.of(ConvexPeer.class.getResource("ConvexPeer.class").toURI());
                container.withCopyFileToContainer(
                        MountableFile.forHostPath(peerClass),
                        HOME
                                + "/classes/org/apache/seatunnel/e2e/connector/convex/ConvexPeer.class");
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
                                HOME + "/libs/" + jar.getFileName());
                    }
                }
            } catch (URISyntaxException invalid) {
                throw new IOException("Cannot locate Convex sink fixture resources", invalid);
            }
        }

        private Container.ExecResult peer() throws Exception {
            return server.execInContainer(
                    "java",
                    "-cp",
                    HOME + "/classes:" + HOME + "/libs/*",
                    ConvexPeer.class.getName(),
                    HOME);
        }

        private void install(Path file, String name) {
            server.copyFileToContainer(MountableFile.forHostPath(file), HOME + "/" + name);
        }

        private void touch(String name) throws Exception {
            success(server.execInContainer("touch", HOME + "/" + name));
        }

        private boolean exists(String name) throws Exception {
            return server.execInContainer("test", "-f", HOME + "/" + name).getExitCode() == 0;
        }

        private List<String> lines(String name) throws Exception {
            if (!exists(name)) {
                return List.of();
            }
            Container.ExecResult result = server.execInContainer("cat", HOME + "/" + name);
            success(result);
            return result.getStdout()
                    .lines()
                    .filter(line -> !line.isBlank())
                    .collect(Collectors.toList());
        }

        private long checkpoints(String jobId) throws Exception {
            URI uri =
                    new URI(
                            "http",
                            null,
                            server.getHost(),
                            server.getMappedPort(8080),
                            "/jobs/checkpoints/" + jobId,
                            null,
                            null);
            HttpResponse<String> response =
                    checkpoints.send(
                            HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).build(),
                            BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                return 0L;
            }
            long count = 0L;
            for (JsonNode pipeline : JSON.readTree(response.body()).path("pipelines")) {
                count += pipeline.path("counts").path("completed").asLong();
            }
            return count;
        }
    }
}
