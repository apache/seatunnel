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
package org.apache.seatunnel.e2e.connector.databrickslakehouse;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseRecoveryProbe;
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
import java.math.BigDecimal;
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
import java.util.Iterator;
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
 * Verifies real Zeta jobs across workspace staging, ordered Delta SQL and resumable journals.
 *
 * <p>The independent HTTPS peer validates native request and recovery semantics. Cloud SQL
 * execution remains a separate provider integration boundary and is not represented as verified
 * here.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class LakehouseIT extends TestSuiteBase {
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
        trust = identity("trusted", LakehousePeer.HOST);
        wrongTrust = identity("untrusted", LakehousePeer.HOST);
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
    void appendsDuplicateOccurrencesAndPreservesNativeUnicodeAndNulls() throws Exception {
        Settings s = basic("append");
        JsonNode row = payload("A", 1, "comma,\"quote\"\n数据", null);
        s.rows.add(input("INSERT", "A", 1, "comma,\"quote\"\n数据", null));
        s.rows.add(input("INSERT", "A", 1, "comma,\"quote\"\n数据", null));
        program(s.name, control());
        success(run(s));
        assertRows(s.name, List.of(row, row));
        assertEquals(1, sql(s.name).size());
        assertEquals(1, suffixFiles(s.name, ".done"));
        assertEquals(0, suffixFiles(s.name, ".json"));
    }

    @Test
    void retainsPreciseDecimalsBytesUtcTimestampsAndNestedTypesInTypedStaging() throws Exception {
        Settings s = basic("types");
        s.fields =
                "{\"tenant\":\"string\",\"id\":\"bigint\",\"amount\":\"decimal(38,18)\",\"raw\":\"bytes\",\"wall\":\"timestamp\",\"instant\":\"timestamp_tz\",\"day\":\"date\",\"clock\":\"time\",\"active\":\"boolean\",\"nested\":\"{child=string,values=array<bigint>}\",\"labels\":\"map<string,string>\"}";
        String amount = "12345678901234567890.123456789012345678";
        JsonNode nested = JSON.readTree("{\"child\":\"数据\",\"values\":[-1,null,2]}");
        JsonNode labels = JSON.readTree("{\"empty\":\"\",\"nullable\":null}");
        s.rows.add(
                input(
                        "INSERT",
                        List.of(
                                "tenant", "id", "amount", "raw", "wall", "instant", "day", "clock",
                                "active", "nested", "labels"),
                        "A",
                        Long.MAX_VALUE,
                        amount,
                        "AAH/",
                        "2026-11-28T12:34:56.123456",
                        "2026-11-28T12:34:56.123456+08:00",
                        "2026-11-28",
                        "23:59:59.123456",
                        true,
                        nested,
                        labels));
        ObjectNode expected =
                JSON.createObjectNode()
                        .put("tenant", "A")
                        .put("id", Long.MAX_VALUE)
                        .put("amount", new BigDecimal(amount))
                        .put("raw", "AAH/")
                        .put("wall", "2026-11-28T12:34:56.123456")
                        .put("instant", "2026-11-28T04:34:56.123456Z")
                        .put("day", "2026-11-28")
                        .put("clock", "23:59:59.123456")
                        .put("active", true);
        expected.set("nested", nested);
        expected.set("labels", labels);
        program(s.name, control());
        success(run(s));
        assertRows(s.name, List.of(expected));
        String generated = sql(s.name).get(0).path("statement").asText();
        for (String type :
                List.of(
                        "DECIMAL(38,18)",
                        "BINARY",
                        "TIMESTAMP_NTZ",
                        "TIMESTAMP",
                        "ARRAY<BIGINT>",
                        "MAP<STRING,STRING>"))
            assertTrue(generated.replace(" ", "").contains(type), generated);
        List<String> frames = engine.lines(s.name + ".frames");
        assertEquals(1, frames.size());
        assertEquals(
                JSON.readTree(expected.toString()),
                JSON.readTree(JSON.readTree(frames.get(0)).path("row_payload").asText()));
    }

    @Test
    void mergesRepeatedCompositeKeysInSourceOrderAndDeletesOnlyTheirOwnTenant() throws Exception {
        Settings s = basic("merge-order");
        s.mode = "merge";
        s.rows.add(input("INSERT", "A", 1, "old", null));
        s.rows.add(input("INSERT", "B", 1, "untouched", null));
        s.rows.add(input("UPDATE_BEFORE", "A", 1, "old", null));
        s.rows.add(input("UPDATE_AFTER", "A", 1, "new", null));
        s.rows.add(input("DELETE", "A", 1, "ignored-delete-payload", "ignored"));
        program(s.name, control());
        success(run(s));
        assertRows(s.name, List.of(payload("B", 1, "untouched", null)));
        assertEquals(3, sql(s.name).size());
        assertEquals(3, suffixFiles(s.name, ".done"));
        List<String> frames = engine.lines(s.name + ".frames");
        assertEquals(4, frames.size());
        JsonNode delete = JSON.readTree(frames.get(3));
        assertEquals("DELETE", delete.path("row_operation").asText());
        assertEquals(
                JSON.readTree(payload("A", 1, null, null).toString()),
                JSON.readTree(delete.path("row_payload").asText()));
    }

    @Test
    void distinguishesExplicitInsertUpdateUpsertAndDeleteWithoutLoadingTheOperationColumn()
            throws Exception {
        Settings s = operations("operations");
        s.rows.add(input("INSERT", "A", 1, "created", null, "INSERT"));
        s.rows.add(input("INSERT", "A", 1, "changed", null, "UPDATE"));
        s.rows.add(input("INSERT", "A", 2, "must-not-insert", null, "UPDATE"));
        s.rows.add(input("INSERT", "A", 2, "upserted", null, "UPSERT"));
        s.rows.add(input("INSERT", "A", 1, null, null, "DELETE"));
        program(s.name, control());
        success(run(s));
        assertRows(s.name, List.of(payload("A", 2, "upserted", null)));
        for (String line : engine.lines(s.name + ".frames"))
            assertFalse(JSON.readTree(JSON.readTree(line).path("row_payload").asText()).has("op"));
        assertEquals(3, sql(s.name).size());
    }

    @Test
    void failsDuplicateInsertsRatherThanTurningThemIntoUpserts() throws Exception {
        Settings s = basic("duplicate-insert");
        s.mode = "merge";
        s.rows.add(input("INSERT", "A", 1, "first", null));
        s.rows.add(input("INSERT", "A", 1, "second", null));
        fails(s, control(), "FAILED");
        assertRows(s.name, List.of(payload("A", 1, "first", null)));
        assertEquals(2, sql(s.name).size());
        assertEquals(1, suffixFiles(s.name, ".done"));
        assertEquals(1, suffixFiles(s.name, ".json"));
    }

    @Test
    void rejectsChangedPreimageKeysNullKeysAndAppendChangelogRowsBeforeMutation() throws Exception {
        Settings changed = basic("changed-key");
        changed.mode = "merge";
        changed.rows.add(input("UPDATE_BEFORE", "A", 1, "old", null));
        changed.rows.add(input("UPDATE_AFTER", "A", 2, "new", null));
        fails(changed, control(), "matching after-image key");
        assertEquals(0, sql(changed.name).size());
        Settings missing = basic("null-key");
        missing.mode = "merge";
        missing.rows.add(input("INSERT", "A", null, "bad", null));
        fails(missing, control(), "key");
        assertEquals(0, sql(missing.name).size());
        Settings append = basic("append-delete");
        append.rows.add(input("DELETE", "A", 1, null, null));
        fails(append, control(), "INSERT rows only");
        assertEquals(0, sql(append.name).size());
    }

    @Test
    void finishesEmptyInputWithoutAuthenticatingOrCreatingRemoteObjects() throws Exception {
        Settings s = basic("empty");
        program(s.name, control());
        success(run(s));
        assertEquals(List.of(), engine.lines(s.name + ".requests"));
        assertEquals(0, sql(s.name).size());
    }

    @Test
    void sealsExactRowBoundariesAndNeverSilentlyDropsAnOversizedCheckpoint() throws Exception {
        Settings s = basic("batch-bounds");
        s.batch = 2;
        for (int i = 0; i < 5; i++) s.rows.add(input("INSERT", "A", i, "row" + i, null));
        program(s.name, control());
        success(run(s));
        assertEquals(3, sql(s.name).size());
        assertEquals(3, suffixFiles(s.name, ".done"));
        assertEquals(5, engine.workspace(s.name).path("rows").size());
        Settings limit = basic("file-limit");
        limit.batch = 1;
        limit.files = 1;
        for (int i = 0; i < 3; i++) limit.rows.add(input("INSERT", "A", i, "row", null));
        fails(limit, control(), "max_files_per_checkpoint");
        assertEquals(0, sql(limit.name).size());
        assertEquals(1, suffixFiles(limit.name, ".json"));
    }

    @Test
    void rejectsExcessiveUtf8AndSubMicrosecondTimestampLossBeforeAnySql() throws Exception {
        Settings large = basic("large-row");
        large.bytes = 256;
        large.rows.add(input("INSERT", "A", 1, "数据".repeat(200), null));
        fails(large, control(), "batch_bytes");
        assertEquals(0, sql(large.name).size());
        Settings precision = basic("timestamp-precision");
        precision.fields = "{\"tenant\":\"string\",\"id\":\"bigint\",\"instant\":\"timestamp_tz\"}";
        precision.rows.add(
                input(
                        "INSERT",
                        List.of("tenant", "id", "instant"),
                        "A",
                        1,
                        "2026-11-28T00:00:00.123456789Z"));
        fails(precision, control(), "microsecond precision");
        assertEquals(0, sql(precision.name).size());
    }

    @Test
    void verifiesImmutableUploadCollisionsAndNeverOverwritesDifferentRemoteBytes()
            throws Exception {
        Settings same = basic("same-collision");
        same.rows.add(input("INSERT", "A", 1, "same", null));
        program(same.name, control().put("inject_collision", true));
        success(run(same));
        assertRows(same.name, List.of(payload("A", 1, "same", null)));
        assertEquals(1, sql(same.name).size());
        Settings changed = basic("changed-collision");
        changed.rows.add(input("INSERT", "A", 1, "ours", null));
        fails(
                changed,
                control().put("inject_collision", true).put("corrupt_collision", true),
                "different content");
        assertEquals(0, sql(changed.name).size());
        assertEquals(0, suffixFiles(changed.name, ".done"));
    }

    @Test
    void waitsForNativePendingRunningSuccessAndPreservesFilesOnTerminalFailures() throws Exception {
        Settings s = basic("pending");
        s.rows.add(input("INSERT", "A", 1, "row", null));
        ObjectNode c = control().put("initial_state", "PENDING");
        c.putArray("poll_states").add("RUNNING").add("SUCCEEDED");
        program(s.name, c);
        success(run(s));
        assertRows(s.name, List.of(payload("A", 1, "row", null)));
        long polls =
                engine.lines(s.name + ".requests").stream()
                        .filter(line -> line.contains("/sql/statements/statement-"))
                        .count();
        assertTrue(polls >= 2);
        assertEquals(1, suffixFiles(s.name, ".done"));
        for (String state : List.of("FAILED", "CANCELED")) {
            Settings failed = basic("terminal-" + state);
            failed.rows.add(input("INSERT", "A", 1, "row", null));
            fails(failed, control().put("initial_state", state), state);
            assertEquals(1, sql(failed.name).size());
            assertEquals(1, suffixFiles(failed.name, ".statement"));
            assertEquals(0, suffixFiles(failed.name, ".done"));
            assertEquals(1, suffixFiles(failed.name, ".json"));
        }
    }

    @Test
    void neverRetriesAnUnknownOrRejectedSqlSubmissionEvenWhenSafeReadsMayRetry() throws Exception {
        for (boolean disconnect : List.of(false, true)) {
            Settings s = basic(disconnect ? "unknown-sql" : "rejected-sql");
            s.mode = "merge";
            s.retries = 3;
            s.rows.add(input("INSERT", "A", 1, "row", null));
            ObjectNode c = control();
            if (disconnect) c.put("drop_submit", true);
            else c.put("submit_status", 503);
            fails(s, c, "unconfirmed");
            assertEquals(1, sql(s.name).size());
            assertEquals(1, suffixFiles(s.name, ".intent"));
            assertEquals(0, suffixFiles(s.name, ".statement"));
            assertEquals(0, suffixFiles(s.name, ".done"));
            assertEquals(1, suffixFiles(s.name, ".json"));
        }
    }

    @Test
    void retriesTransientFileReadsWithinBoundsWithoutRepeatingTheMutation() throws Exception {
        Settings s = basic("read-retry");
        s.retries = 2;
        s.rows.add(input("INSERT", "A", 1, "row", null));
        program(s.name, control().put("transient_gets", 2));
        success(run(s));
        assertRows(s.name, List.of(payload("A", 1, "row", null)));
        assertEquals(1, sql(s.name).size());
        long lookups =
                engine.lines(s.name + ".requests").stream()
                        .filter(line -> line.contains("GET") && line.contains(".done"))
                        .count();
        assertEquals(3, lookups);
    }

    @Test
    void verifiesTrustHostnameAndRedirectIsolationForWorkspaceCredentials() throws Exception {
        Settings untrusted = basic("untrusted");
        untrusted.trust = wrongTrust;
        untrusted.rows.add(input("INSERT", "A", 1, "row", null));
        fails(untrusted, control(), "certificate");
        assertEquals(List.of(), engine.lines(untrusted.name + ".requests"));
        selectIdentity("wrong-name");
        Settings hostname = basic("hostname");
        hostname.trust = wrongNameTrust;
        hostname.rows.add(input("INSERT", "A", 1, "row", null));
        fails(hostname, control(), "certificate");
        selectIdentity("trusted");
        Settings redirect = basic("redirect");
        redirect.rows.add(input("INSERT", "A", 1, "row", null));
        fails(redirect, control().put("redirect", true), "HTTP 302");
        assertEquals(1, engine.lines(redirect.name + ".requests").size());
    }

    @Test
    void createsOnlyTheConfiguredDeltaTableAndUsesExplicitAdditiveSchemaEvolution()
            throws Exception {
        Settings s = basic("create");
        s.create = true;
        s.evolve = true;
        s.extras = "{\"partition_by\":[\"tenant\"]}";
        s.rows.add(input("INSERT", "A", 1, "row", null));
        program(s.name, control());
        success(run(s));
        assertRows(s.name, List.of(payload("A", 1, "row", null)));
        List<JsonNode> commands = sql(s.name);
        assertEquals(2, commands.size());
        assertTrue(
                commands.get(0).path("statement").asText().contains("PARTITIONED BY (`tenant`)"));
        assertTrue(commands.get(1).path("statement").asText().contains("'mergeSchema' = 'true'"));
        Settings merge = basic("evolve-merge");
        merge.mode = "merge";
        merge.evolve = true;
        merge.rows.add(input("INSERT", "A", 1, "row", null));
        program(merge.name, control());
        success(run(merge));
        assertTrue(
                sql(merge.name)
                        .get(0)
                        .path("statement")
                        .asText()
                        .contains("MERGE WITH SCHEMA EVOLUTION INTO"));
    }

    @Test
    void retainsCommittedFilesWhenPurgeIsDisabledAndRejectsForeignOrMalformedSqlIds()
            throws Exception {
        Settings retained = basic("retain");
        retained.purge = false;
        retained.rows.add(input("INSERT", "A", 1, "row", null));
        program(retained.name, control());
        success(run(retained));
        assertEquals(1, suffixFiles(retained.name, ".json"));
        assertEquals(1, suffixFiles(retained.name, ".done"));
        Settings id = basic("wrong-id");
        id.rows.add(input("INSERT", "A", 1, "row", null));
        ObjectNode c = control().put("initial_state", "PENDING").put("wrong_poll_id", true);
        c.putArray("poll_states").add("SUCCEEDED");
        fails(id, c, "identity or state");
        assertEquals(1, sql(id.name).size());
        assertEquals(0, suffixFiles(id.name, ".done"));
        Settings malformed = basic("malformed-sql");
        malformed.rows.add(input("INSERT", "A", 1, "row", null));
        fails(
                malformed,
                control()
                        .put(
                                "raw_submit_response",
                                "{\"statement_id\":\"a\",\"statement_id\":\"b\",\"status\":{\"state\":\"SUCCEEDED\"}}"),
                "SQL response");
        assertEquals(1, sql(malformed.name).size());
        assertEquals(0, suffixFiles(malformed.name, ".done"));
    }

    @Test
    void cancelsAPendingKnownStatementWithoutCompletingOrPurgingItsData() throws Exception {
        Settings s = basic("cancel");
        s.statement = 300000;
        s.rows.add(input("INSERT", "A", 1, "row", null));
        ObjectNode c = control().put("initial_state", "PENDING");
        c.putArray("poll_states").add("PENDING");
        program(s.name, c);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> suffixFiles(s.name, ".statement") == 1);
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            assertEquals(0, suffixFiles(s.name, ".done"));
            assertEquals(1, suffixFiles(s.name, ".json"));
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void enforcesTheRequestDeadlineAgainstContinuousIncompleteSqlResponseBytes() throws Exception {
        Settings s = basic("trickle");
        s.request = 1000;
        s.statement = 1000;
        s.rows.add(input("INSERT", "A", 1, "row", null));
        fails(s, control().put("trickle_sql", true), "unconfirmed");
        assertEquals(1, sql(s.name).size());
        assertEquals(0, suffixFiles(s.name, ".done"));
    }

    @Test
    void restoresCompletedAppendAndMergeSavepointsWithoutSubmittingSqlOrDuplicatingRows()
            throws Exception {
        for (String mode : List.of("append", "merge")) {
            Settings s = basic("savepoint-" + mode);
            s.mode = mode;
            s.config = "/lakehouse-terminal.conf";
            s.rows.add(input("INSERT", "A", 1, "committed", null));
            List<JsonNode> wanted = List.of(payload("A", 1, "committed", null));
            program(s.name, control());
            String id = jobId();
            Future<Container.ExecResult> running =
                    tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
            try {
                Awaitility.await()
                        .atMost(45, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertRows(s.name, wanted));
                Awaitility.await()
                        .atMost(15, TimeUnit.SECONDS)
                        .until(() -> suffixFiles(s.name, ".done") == 1);
                success(engine.savepointJob(id));
                running.get(30, TimeUnit.SECONDS);
            } finally {
                if (!running.isDone()) {
                    engine.cancelJob(id);
                    running.cancel(true);
                }
            }
            String restored = "restored-" + s.name;
            program(restored, control().put("preserve_workspace", true));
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
                assertEquals(0, sql(restored).size());
                // No request may be necessary when both the source and commit state are terminal.
                assertRows(engine.exists(restored + ".workspace") ? restored : s.name, wanted);
            } finally {
                if (!resumed.isDone()) engine.cancelJob(id);
                resumed.get(30, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void restoresKnownStatementsWithoutResubmissionAndRejectsUnknownExpiredOrAlteredJournals()
            throws Exception {
        for (String mode : List.of("done", "known", "unknown", "expired", "corrupt")) {
            String name = "probe-" + mode;
            ObjectNode first = control(), second = control().put("preserve_workspace", true);
            if (mode.equals("known") || mode.equals("expired"))
                first.put("initial_state", "PENDING").put("invalid_poll_json", true);
            if (mode.equals("unknown")) first.put("drop_submit", true);
            if (mode.equals("expired")) second.put("missing_statements", true);
            if (mode.equals("corrupt")) second.put("corrupt_journal_suffix", ".done");
            if (mode.equals("known")) second.putArray("poll_states").add("SUCCEEDED");
            program(name + "-first", first);
            Path script = Files.createTempFile(directory, "recovery-", ".json");
            Files.writeString(script, second.toString());
            engine.install(script, name + "-second.json");
            success(engine.probe(mode, name));
            active = name + "-second";
            assertFalse(engine.exists(name + "-first.invalid"));
            assertFalse(engine.exists(name + "-second.invalid"));
            assertEquals(1, sql(name + "-first").size());
            assertEquals(0, sql(name + "-second").size());
            if (!mode.equals("expired"))
                assertRows(
                        name + "-second", List.of(payload("A", 1, "synthetic-stage-value", null)));
            if (mode.equals("known") || mode.equals("done"))
                assertEquals(1, suffixFiles(name + "-second", ".done"));
            if (mode.equals("unknown") || mode.equals("expired")) {
                assertEquals(0, suffixFiles(name + "-second", ".done"));
                assertEquals(1, suffixFiles(name + "-second", ".json"));
            }
        }
        program("probe-zero", control());
        success(engine.probe("zero", "probe-zero"));
        assertEquals(List.of(), engine.lines("probe-zero.requests"));
    }

    private static Settings basic(String name) {
        return new Settings(name);
    }

    private static Settings operations(String name) {
        Settings s = basic(name);
        s.mode = "merge";
        s.extras = "{\"operation_column\":\"op\"}";
        s.fields =
                "{\"tenant\":\"string\",\"id\":\"bigint\",\"body\":\"string\",\"nullable\":\"string\",\"op\":\"string\"}";
        return s;
    }

    private static JsonNode input(
            String kind, String tenant, Number id, String body, String nullable) {
        return input(kind, List.of("tenant", "id", "body", "nullable"), tenant, id, body, nullable);
    }

    private static JsonNode input(
            String kind, String tenant, Number id, String body, String nullable, String operation) {
        return input(
                kind,
                List.of("tenant", "id", "body", "nullable", "op"),
                tenant,
                id,
                body,
                nullable,
                operation);
    }

    private static JsonNode input(String kind, List<String> names, Object... values) {
        assertEquals(names.size(), values.length);
        ObjectNode row = JSON.createObjectNode().put("kind", kind);
        ObjectNode fields = row.putObject("fields");
        for (int index = 0; index < names.size(); index++) {
            fields.set(names.get(index), JSON.valueToTree(values[index]));
        }
        return row;
    }

    private static JsonNode payload(String tenant, long id, String body, String nullable) {
        return JSON.createObjectNode()
                .put("tenant", tenant)
                .put("id", id)
                .put("body", body)
                .put("nullable", nullable);
    }

    private void program(String name, ObjectNode control) throws Exception {
        Path script = Files.createTempFile(directory, "script-", ".json");
        Files.writeString(script, control.toString());
        engine.install(script, name + ".json");
        Path selected = Files.createTempFile(directory, "active-", ".txt");
        Files.writeString(selected, name);
        engine.install(selected, "active");
        active = name;
    }

    private static ObjectNode control() {
        return JSON.createObjectNode();
    }

    private Container.ExecResult run(Settings s) throws Exception {
        return engine.executeJob(s.file(), jobId(), s.variables());
    }

    private void fails(Settings s, ObjectNode control, String reason) throws Exception {
        program(s.name, control);
        Container.ExecResult result = run(s);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(LakehousePeer.SECRET), "bearer token leaked");
        assertFalse(output.contains("private-provider-message"), "provider description leaked");
        assertFalse(engine.exists(s.name + ".invalid"), s.name);
    }

    private List<JsonNode> sql(String name) throws Exception {
        List<JsonNode> result = new ArrayList<>();
        for (String line : engine.lines(name + ".sql")) result.add(JSON.readTree(line));
        return result;
    }

    private void assertRows(String name, List<JsonNode> wanted) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), expected = new HashMap<>();
        engine.workspace(name).path("rows").forEach(row -> actual.merge(row, 1, Integer::sum));
        for (JsonNode row : wanted) expected.merge(JSON.readTree(row.toString()), 1, Integer::sum);
        assertEquals(expected, actual, name);
    }

    private long suffixFiles(String name, String suffix) throws Exception {
        long count = 0;
        for (Iterator<String> fields = engine.workspace(name).path("files").fieldNames();
                fields.hasNext(); ) if (fields.next().endsWith(suffix)) ++count;
        return count;
    }

    private void selectIdentity(String identity) throws Exception {
        if (identity.equals("trusted") && !engine.exists("identity")) return;
        Path file = Files.createTempFile(directory, "identity-", ".txt");
        Files.writeString(file, identity);
        engine.install(file, "identity");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.lines("identity-ready").equals(List.of(identity)));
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
                                LakehousePeer.PASSWORD,
                                "-keypass",
                                LakehousePeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, LakehousePeer.PASSWORD.toCharArray());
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
     * Defines independent scripted source records and bounded native sink options.
     *
     * <p>JSON schema and rows remain raw configuration values, supplied as separate argv elements.
     */
    private static final class Settings {
        final String name;
        String mode = "append", trust = LakehouseIT.trust, config = "/lakehouse.conf";
        String extras = "{}",
                fields =
                        "{\"tenant\":\"string\",\"id\":\"bigint\",\"body\":\"string\",\"nullable\":\"string\"}";
        List<JsonNode> rows = new ArrayList<>();
        int batch = 1000,
                bytes = 2097152,
                files = 128,
                request = 5000,
                statement = 30000,
                retries = 0,
                parallel = 1;
        boolean purge = true, create, evolve;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        String[] variables() {
            ArrayNode data = JSON.createArrayNode();
            rows.forEach(data::add);
            return new String[] {
                "api.output=" + name,
                "api.rows=" + data,
                "api.fields=" + fields,
                "api.keys=" + (mode.equals("merge") ? "[\"tenant\",\"id\"]" : "[]"),
                "api.count=" + rows.size(),
                "api.mode=" + mode,
                "api.token=" + LakehousePeer.SECRET,
                "api.certificate=" + trust,
                "api.batch=" + batch,
                "api.bytes=" + bytes,
                "api.files=" + files,
                "api.request=" + request,
                "api.statement=" + statement,
                "api.retries=" + retries,
                "api.parallel=" + parallel,
                "api.purge=" + purge,
                "api.create=" + create,
                "api.evolve=" + evolve,
                "api.extras=" + extras
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/lakehouse-peer";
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
            container.withExtraHost(LakehousePeer.HOST, "127.0.0.1");
            container.withExtraHost("lakehouse-trap.invalid", "127.0.0.1");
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
                stage(container, LakehousePeer.class);
                stage(container, LakehouseRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java workspace fixture", failure);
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
                    LakehousePeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode, String name) throws Exception {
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
                    LakehouseRecoveryProbe.class.getName(),
                    PEER + "/trusted.pem",
                    mode,
                    PEER,
                    name);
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

        private JsonNode workspace(String name) throws Exception {
            if (!exists(name + ".workspace"))
                return JSON.readTree("{\"files\":{},\"rows\":[],\"statements\":[]}");
            Container.ExecResult result =
                    server.execInContainer("cat", PEER + "/" + name + ".workspace");
            success(result);
            return JSON.readTree(result.getStdout());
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
