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
package org.apache.seatunnel.e2e.connector.tableaucrm;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.tableaucrm.TableauRecoveryProbe;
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
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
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
 * Verifies native CRM Analytics uploads and recovery through real Java 11 Zeta jobs.
 *
 * <p>Independent tenant fixtures check exact owner queries, CSV/gzip parts, declared operations and
 * checkpoint admission without connecting to a live Salesforce organization.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class TableauIT extends TestSuiteBase {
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
        trust = identity("trusted", TableauPeer.HOST + ",dns:" + TableauPeer.LOGIN);
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair keys = generator.generateKeyPair();
        Files.write(directory.resolve("jwt-public.der"), keys.getPublic().getEncoded());
        Files.writeString(
                directory.resolve("jwt-private.pem"),
                "-----BEGIN PRIVATE KEY-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getPrivate().getEncoded())
                        + "\n-----END PRIVATE KEY-----\n");
        wrongTrust = identity("untrusted", TableauPeer.HOST);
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
    void appendsExactCsvValuesAndRetainsDuplicateOccurrences() throws Exception {
        Settings s = new Settings("append");
        ObjectNode row = row("a", "comma,\"quoted\"\r\n数据", "");
        s.rows.add(input("INSERT", row));
        s.rows.add(input("INSERT", row));
        ObjectNode old = row("unrelated", "keep", null);
        ObjectNode c = control();
        c.putArray("seed").add(old);
        program(s.name, c);
        success(run(s));
        assertRows(s.name, List.of(old, row, row));
        assertEquals(1, engine.lines(s.name + ".headers").size());
        assertEquals(1, engine.lines(s.name + ".process").size());
        String csv = decodedCsv(s.name);
        assertTrue(csv.contains("\"comma,\"\"quoted\"\"\r\n数据\""));
        assertTrue(csv.contains("\"\""));
    }

    @Test
    void upsertsAndDeletesOnlyTheConfiguredNativeTextIdentity() throws Exception {
        Settings s = new Settings("upsert");
        s.operation = "UPSERT";
        s.rows.add(input("UPDATE_AFTER", row("a", "changed", null)));
        s.rows.add(input("INSERT", row("b", "new", "")));
        ObjectNode c = control();
        c.putArray("seed").add(row("a", "old", null)).add(row("untouched", "keep", null));
        program(s.name, c);
        success(run(s));
        assertRows(
                s.name,
                List.of(
                        row("a", "changed", null),
                        row("b", "new", ""),
                        row("untouched", "keep", null)));
        Settings d = new Settings("delete");
        d.operation = "DELETE";
        d.fields = "{\"id\":\"string\"}";
        d.rows.add(input("DELETE", JSON.createObjectNode().put("id", "a")));
        d.rows.add(input("INSERT", JSON.createObjectNode().put("id", "missing")));
        ObjectNode seed = control();
        seed.putArray("seed").add(row("a", "remove", null)).add(row("b", "keep", null));
        program(d.name, seed);
        success(run(d));
        assertRows(d.name, List.of(row("b", "keep", null)));
        assertEquals(1, engine.lines(d.name + ".process").size());
    }

    @Test
    void replacesOnlyACompleteDeclaredOverwriteAndSupportsHeaderOnlySchemaInference()
            throws Exception {
        for (boolean noMetadata : List.of(false, true)) {
            Settings s = overwrite(noMetadata ? "overwrite-header" : "overwrite-metadata", 2);
            s.noMetadata = noMetadata;
            s.rows.add(input("INSERT", row("a", "one", null)));
            s.rows.add(input("INSERT", row("b", "two", "")));
            ObjectNode c = control();
            c.putArray("seed").add(row("old", "remove", null));
            program(s.name, c);
            success(run(s));
            assertRows(s.name, List.of(row("a", "one", null), row("b", "two", "")));
            JsonNode header = JSON.readTree(engine.lines(s.name + ".headers").get(0));
            assertEquals(!noMetadata, header.has("MetadataJson"));
            assertEquals(1, engine.lines(s.name + ".process").size());
        }
    }

    @Test
    void preservesTheBaseDatasetWhenExplicitlyCreatingATimestampedOverwriteAlias()
            throws Exception {
        Settings s = overwrite("timestamp-alias", 1);
        s.timestampAlias = true;
        s.rows.add(input("INSERT", row("a", "new", null)));
        ObjectNode old = row("old", "keep", null);
        ObjectNode c = control();
        c.putArray("seed").add(old);
        program(s.name, c);
        success(run(s));
        assertRows(s.name, List.of(old));
        String alias =
                engine.workspace(s.name).path("headers").get(0).path("EdgemartAlias").asText();
        assertTrue(alias.matches("fixtureDataset_[0-9]{13}"));
        assertEquals(1, engine.workspace(s.name).path("datasets").path(alias).size());
        assertEquals(
                "a",
                engine.workspace(s.name).path("datasets").path(alias).get(0).path("id").asText());
    }

    @Test
    void reassemblesOneGzipMemberAcrossContiguousPartsBeforeProcessing() throws Exception {
        Settings s = new Settings("multipart");
        byte[] bytes = new byte[12000];
        new Random(19371).nextBytes(bytes);
        String body = Base64.getEncoder().encodeToString(bytes);
        s.rows.add(input("INSERT", row("a", body, null)));
        program(s.name, control());
        success(run(s));
        assertRows(s.name, List.of(row("a", body, null)));
        List<String> parts = engine.lines(s.name + ".parts");
        assertTrue(parts.size() > 1);
        for (int i = 0; i < parts.size(); i++) {
            JsonNode part = JSON.readTree(parts.get(i));
            assertEquals(i + 1, part.path("PartNumber").asInt());
            int count = Base64.getDecoder().decode(part.path("DataFile").asText()).length;
            assertTrue(count > 0 && count <= 1024);
            if (i + 1 < parts.size()) assertEquals(1024, count);
        }
        assertEquals(1, engine.lines(s.name + ".process").size());
    }

    @Test
    void preservesFixedPointAndDeclaredDateFormatsWithoutFloatingPointRounding() throws Exception {
        Settings s = new Settings("numeric-date");
        s.fields = "{\"id\":\"string\",\"amount\":\"decimal(18,2)\",\"instant\":\"timestamp_tz\"}";
        s.metadata = metadata(s.fields, false);
        field(s.metadata, "amount")
                .put("type", "Numeric")
                .put("precision", 18)
                .put("scale", 2)
                .put("defaultValue", "0");
        field(s.metadata, "instant")
                .put("type", "Date")
                .put("format", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX");
        ObjectNode input =
                JSON.createObjectNode()
                        .put("id", "a")
                        .put("amount", "1234567890123.45")
                        .put("instant", "2026-11-28T12:34:56.123456+08:00");
        s.rows.add(input("INSERT", input));
        program(s.name, control());
        success(run(s));
        assertRows(s.name, List.of(input));
        assertTrue(decodedCsv(s.name).contains("1234567890123.45"));
    }

    @Test
    void checksInclusiveNativeNumericBoundsAndRejectsTheFirstOutOfRangeValue() throws Exception {
        Settings s = new Settings("numeric-boundary");
        s.fields = "{\"id\":\"string\",\"amount\":\"bigint\"}";
        s.metadata = metadata(s.fields, false);
        field(s.metadata, "amount")
                .put("type", "Numeric")
                .put("precision", 18)
                .put("scale", 0)
                .put("defaultValue", "0");
        s.rows.add(
                input(
                        "INSERT",
                        JSON.createObjectNode()
                                .put("id", "max")
                                .put("amount", 36028797018963967L)));
        s.rows.add(
                input(
                        "INSERT",
                        JSON.createObjectNode()
                                .put("id", "min")
                                .put("amount", -36028797018963968L)));
        program(s.name, control());
        success(run(s));
        assertRows(
                s.name,
                List.of(
                        JSON.createObjectNode().put("id", "max").put("amount", "36028797018963967"),
                        JSON.createObjectNode()
                                .put("id", "min")
                                .put("amount", "-36028797018963968")));
        Settings bad = new Settings("numeric-overflow");
        bad.fields = s.fields;
        bad.metadata = s.metadata.deepCopy();
        bad.rows.add(
                input(
                        "INSERT",
                        JSON.createObjectNode()
                                .put("id", "bad")
                                .put("amount", 36028797018963968L)));
        fails(bad, control(), "native precision");
        assertEquals(0, engine.lines(bad.name + ".headers").size());
    }

    @Test
    void rejectsInvalidMetadataUniqueIdsKindsAndUploadSizeBeforeCreatingAHeader() throws Exception {
        Settings unique = new Settings("append-unique");
        unique.metadata = metadata(unique.fields, true);
        unique.rows.add(input("INSERT", row("a", "body", null)));
        fails(unique, control(), "unique text key");
        assertEquals(0, engine.lines(unique.name + ".headers").size());
        Settings missing = new Settings("missing-key");
        missing.operation = "UPSERT";
        missing.rows.add(input("INSERT", row("", "body", null)));
        fails(missing, control(), "unique ID value");
        assertEquals(0, engine.lines(missing.name + ".headers").size());
        Settings kind = new Settings("append-delete");
        kind.rows.add(input("DELETE", row("a", "body", null)));
        fails(kind, control(), "row kind");
        assertEquals(0, engine.lines(kind.name + ".headers").size());
        Settings large = new Settings("upload-budget");
        large.maxBytes = 1024;
        large.rows.add(input("INSERT", row("a", "数据".repeat(600), null)));
        fails(large, control(), "max_upload_bytes");
        assertEquals(0, engine.lines(large.name + ".headers").size());
    }

    @Test
    void completesAnEmptyAppendWithoutCreatingOrProcessingAnyRemoteUpload() throws Exception {
        Settings s = new Settings("empty");
        program(s.name, control());
        success(run(s));
        assertEquals(List.of(), engine.lines(s.name + ".requests"));
        assertEquals(0, engine.workspace(s.name).path("headers").size());
    }

    @Test
    void rejectsIncompleteOwnerQueriesForeignHeadersAndAlteredPartNumbering() throws Exception {
        for (String condition :
                List.of(
                        "incomplete_query",
                        "owner_duplicates",
                        "wrong_header_owner",
                        "wrong_part_parent",
                        "wrong_part_number")) {
            Settings s = new Settings("ownership-" + condition);
            s.rows.add(input("INSERT", row("a", "body", null)));
            fails(s, control().put(condition, true), "TableauCRM");
            assertEquals(0, engine.lines(s.name + ".process").size());
        }
    }

    @Test
    void stopsAmbiguousHeaderAndPartCreationWithoutRetryingOrProcessingOrphans() throws Exception {
        for (String condition : List.of("drop_header", "drop_part", "invalid_header_id")) {
            Settings s = new Settings("ambiguous-" + condition);
            s.attempts = 3;
            s.rows.add(input("INSERT", row("a", "body", null)));
            fails(s, control().put(condition, true), "unknown");
            assertEquals(1, engine.lines(s.name + ".headers").size());
            assertEquals(
                    condition.equals("drop_part") ? 1 : 0, engine.lines(s.name + ".parts").size());
            assertEquals(0, engine.lines(s.name + ".process").size());
        }
        Settings zero = new Settings("zero-retry-503");
        zero.attempts = 3;
        zero.rows.add(input("INSERT", row("a", "body", null)));
        fails(zero, control().put("header_http", 503), "unknown");
        long posts =
                engine.lines(zero.name + ".requests").stream()
                        .filter(line -> line.contains("POST"))
                        .count();
        assertEquals(1, posts);
    }

    @Test
    void confirmsALostProcessAcknowledgementUsingReadsWithoutASecondPatch() throws Exception {
        Settings s = new Settings("lost-process");
        s.rows.add(input("INSERT", row("a", "body", null)));
        program(s.name, control().put("drop_process_reply", true));
        success(run(s));
        assertRows(s.name, List.of(row("a", "body", null)));
        assertEquals(1, engine.lines(s.name + ".process").size());
        Settings denied = new Settings("denied-process");
        denied.rows.add(input("INSERT", row("a", "body", null)));
        fails(denied, control().put("process_http", 401), "401");
        assertEquals(1, engine.lines(denied.name + ".process").size());
        assertRows(denied.name, List.of());
    }

    @Test
    void waitsForSuccessfulProcessingAndFailsWarningsFailuresAndUnknownStates() throws Exception {
        Settings s = new Settings("processing");
        s.rows.add(input("INSERT", row("a", "body", null)));
        ObjectNode c = control();
        c.putArray("states").add("Queued").add("InProgress").add("Completed");
        program(s.name, c);
        success(run(s));
        assertRows(s.name, List.of(row("a", "body", null)));
        for (String state : List.of("Failed", "CompletedWithWarnings", "NotProcessed", "Aborted")) {
            Settings bad = new Settings("processing-" + state);
            bad.rows.add(input("INSERT", row("a", "body", null)));
            ObjectNode status = control();
            status.putArray("states").add(state);
            fails(bad, status, "TableauCRM");
            assertEquals(1, engine.lines(bad.name + ".process").size());
            assertRows(bad.name, List.of());
        }
    }

    @Test
    void retriesOnlyReadRequestsAndHonorsRetryAfterBeforeStaging() throws Exception {
        Settings s = new Settings("read-retry");
        s.attempts = 2;
        s.rows.add(input("INSERT", row("a", "body", null)));
        program(s.name, control().put("transient_reads", 1).put("retry_after", "1"));
        success(run(s));
        assertRows(s.name, List.of(row("a", "body", null)));
        assertEquals(1, engine.lines(s.name + ".headers").size());
        List<String> requests = engine.lines(s.name + ".requests");
        assertTrue(
                JSON.readTree(requests.get(1)).path("time").asLong()
                                - JSON.readTree(requests.get(0)).path("time").asLong()
                        >= 900);
    }

    @Test
    void verifiesTenantTrustAndHostnameAndNeverForwardsTokensOnRedirect() throws Exception {
        Settings ca = new Settings("untrusted");
        ca.trust = wrongTrust;
        ca.rows.add(input("INSERT", row("a", "body", null)));
        fails(ca, control(), "TLS");
        assertEquals(List.of(), engine.lines(ca.name + ".requests"));
        selectIdentity("wrong-name");
        Settings hostname = new Settings("hostname");
        hostname.trust = wrongNameTrust;
        hostname.rows.add(input("INSERT", row("a", "body", null)));
        fails(hostname, control(), "TLS");
        selectIdentity("trusted");
        Settings redirect = new Settings("redirect");
        redirect.rows.add(input("INSERT", row("a", "body", null)));
        fails(redirect, control().put("redirect", true), "302");
        assertEquals(1, engine.lines(redirect.name + ".requests").size());
    }

    @Test
    void signsAndVerifiesJwtAndRejectsAnOAuthTokenForAnotherTenant() throws Exception {
        Settings s = new Settings("jwt");
        s.jwt = true;
        s.rows.add(input("INSERT", row("a", "body", null)));
        program(s.name, control().put("jwt", true));
        success(run(s));
        assertRows(s.name, List.of(row("a", "body", null)));
        assertTrue(engine.lines(s.name + ".jwt").size() >= 1);
        Settings wrong = new Settings("jwt-tenant");
        wrong.jwt = true;
        wrong.rows.add(input("INSERT", row("a", "body", null)));
        fails(wrong, control().put("jwt", true).put("wrong_tenant", true), "configured tenant");
        for (String request : engine.lines(wrong.name + ".requests"))
            assertEquals(TableauPeer.LOGIN, JSON.readTree(request).path("host").asText());
        assertEquals(0, engine.lines(wrong.name + ".headers").size());
    }

    @Test
    void startsOnlyAnExistingDataflowAfterCompletionAndAcceptsBothNativeReceipts()
            throws Exception {
        for (int status : List.of(200, 201)) {
            Settings s = new Settings("dataflow-" + status);
            s.dataflow = "02K000000000001AAA";
            s.rows.add(input("INSERT", row("a", "body", null)));
            program(s.name, control().put("dataflow_status", status));
            success(run(s));
            assertRows(s.name, List.of(row("a", "body", null)));
            assertEquals(1, engine.lines(s.name + ".dataflow").size());
        }
        Settings lost = new Settings("lost-dataflow");
        lost.dataflow = "02K000000000001AAA";
        lost.rows.add(input("INSERT", row("a", "body", null)));
        fails(lost, control().put("drop_dataflow", true), "unknown");
        assertEquals(1, engine.lines(lost.name + ".dataflow").size());
    }

    @Test
    void enforcesTheProcessingDeadlineWithoutTreatingAnIncompleteResponseAsSuccess()
            throws Exception {
        Settings s = new Settings("deadline");
        s.request = 1500;
        s.rows.add(input("INSERT", row("a", "body", null)));
        fails(s, control().put("trickle_status", true), "TableauCRM");
        assertEquals(0, engine.lines(s.name + ".process").size());
        List<String> started = engine.lines(s.name + ".started"),
                closed = engine.lines(s.name + ".disconnect");
        assertFalse(started.isEmpty());
        assertFalse(closed.isEmpty());
        assertTrue(Long.parseLong(closed.get(0)) - Long.parseLong(started.get(0)) < 5000);
        Settings pending = new Settings("processing-timeout");
        pending.process = 2000;
        pending.rows.add(input("INSERT", row("a", "body", null)));
        ObjectNode c = control();
        c.putArray("states").add("InProgress");
        fails(pending, c, "deadline");
        assertEquals(1, engine.lines(pending.name + ".process").size());
        assertRows(pending.name, List.of());
    }

    @Test
    void refusesAnEarlyOverwriteSavepointBeforeAnyRemoteMutation() throws Exception {
        Settings s = overwrite("early-overwrite", 2);
        s.random = true;
        s.count = 2;
        s.splits = 2;
        s.interval = 60000;
        ObjectNode old = row("old", "keep", null);
        ObjectNode c = control();
        c.putArray("seed").add(old);
        program(s.name, c);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> engine.sinkCount(id) == 1);
            engine.savepointJob(id);
            Container.ExecResult outcome = running.get(40, TimeUnit.SECONDS);
            assertNotEquals(0, outcome.getExitCode(), outcome.getStdout() + outcome.getStderr());
            assertTrue((outcome.getStdout() + outcome.getStderr()).contains("expected_rows"));
            assertEquals(0, engine.lines(s.name + ".headers").size());
            assertRows(s.name, List.of(old));
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void preservesACompletedSavepointWithoutRecreatingUploadsOrStartingDataflowAgain()
            throws Exception {
        Settings s = new Settings("savepoint");
        s.config = "/tableau-terminal.conf";
        s.dataflow = "02K000000000001AAA";
        s.rows.add(input("INSERT", row("a", "committed", null)));
        List<JsonNode> wanted = List.of(row("a", "committed", null));
        program(s.name, control());
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(40, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, wanted));
            Awaitility.await()
                    .atMost(15, TimeUnit.SECONDS)
                    .until(() -> engine.lines(s.name + ".dataflow").size() == 1);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        String restored = "restored-savepoint";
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
            assertRows(restored, wanted);
            assertEquals(0, engine.lines(restored + ".headers").size());
            assertEquals(0, engine.lines(restored + ".process").size());
            assertEquals(0, engine.lines(restored + ".dataflow").size());
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void supportsAnExplicitMetadataHeaderWithoutTreatingItAsDatasetData() throws Exception {
        Settings s = new Settings("metadata-header");
        s.metadata = metadata(s.fields, false);
        s.metadata.putObject("fileFormat").put("numberOfLinesToIgnore", 1);
        s.rows.add(input("INSERT", row("a", "body", null)));
        program(s.name, control());
        success(run(s));
        assertRows(s.name, List.of(row("a", "body", null)));
        String csv = decodedCsv(s.name);
        assertTrue(csv.indexOf("\r\n") > 0);
        JsonNode header = engine.workspace(s.name).path("headers").get(0);
        assertEquals(
                1,
                JSON.readTree(Base64.getDecoder().decode(header.path("MetadataJson").asText()))
                        .path("fileFormat")
                        .path("numberOfLinesToIgnore")
                        .asInt());
    }

    @Test
    void publishesAnExactDeclaredSavepointThenRejectsTheUnexpectedLateRowOnRestore()
            throws Exception {
        Settings s = overwrite("declared-savepoint", 1);
        s.random = true;
        s.count = 2;
        s.splits = 2;
        s.interval = 60000;
        program(s.name, control());
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> engine.sinkCount(id) == 1);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
            assertEquals(1, engine.lines(s.name + ".process").size());
            assertEquals(
                    1, engine.workspace(s.name).path("datasets").path("fixtureDataset").size());
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        String restored = "restored-declared";
        program(restored, control().put("preserve_workspace", true));
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob(s.file(), id, s.variables()));
        try {
            Container.ExecResult result = resumed.get(95, TimeUnit.SECONDS);
            assertNotEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
            assertTrue((result.getStdout() + result.getStderr()).contains("expected_rows"));
            assertEquals(0, engine.lines(restored + ".headers").size());
            assertEquals(0, engine.lines(restored + ".process").size());
            assertEquals(
                    1, engine.workspace(restored).path("datasets").path("fixtureDataset").size());
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
                resumed.cancel(true);
            }
        }
    }

    @Test
    void restoresPreparedAndCompletedReceiptsWithoutProcessingOrphansOrDuplicatingFinalReplay()
            throws Exception {
        for (String mode :
                List.of(
                        "prepared",
                        "completed",
                        "replay",
                        "orphan",
                        "changed",
                        "foreign",
                        "zero",
                        "bounds")) {
            String name = "probe-" + mode;
            program(name, control());
            success(engine.probe(mode));
            boolean empty = mode.equals("zero") || mode.equals("bounds");
            assertEquals(empty ? 0 : 1, engine.lines(name + ".headers").size());
            boolean complete =
                    mode.equals("prepared")
                            || mode.equals("completed")
                            || mode.equals("replay")
                            || mode.equals("changed");
            assertEquals(complete ? 1 : 0, engine.lines(name + ".process").size());
            assertRows(
                    name, complete ? List.of(row("a", "synthetic-stage-value", null)) : List.of());
            if (empty) assertEquals(List.of(), engine.lines(name + ".requests"));
        }
    }

    @Test
    void cancelsAnIncompleteCommitReadWithoutProcessingStagedPartsOrChangingOldData()
            throws Exception {
        Settings s = new Settings("cancel");
        s.request = 3000;
        s.process = 10000;
        s.rows.add(input("INSERT", row("a", "new", null)));
        ObjectNode old = row("old", "keep", null), control = control().put("trickle_status", true);
        control.putArray("seed").add(old);
        program(s.name, control);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(15, TimeUnit.SECONDS);
            assertEquals(1, engine.lines(s.name + ".headers").size());
            assertEquals(0, engine.lines(s.name + ".process").size());
            assertRows(s.name, List.of(old));
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    private static Settings overwrite(String name, long count) {
        Settings s = new Settings(name);
        s.operation = "OVERWRITE";
        s.expected = count;
        s.config = "/tableau-overwrite.conf";
        return s;
    }

    private static ObjectNode row(String id, String body, String nullable) {
        return JSON.createObjectNode().put("id", id).put("body", body).put("nullable", nullable);
    }

    private static JsonNode input(String kind, ObjectNode fields) {
        ObjectNode row = JSON.createObjectNode().put("kind", kind);
        row.set("fields", fields);
        return row;
    }

    private static ObjectNode field(ObjectNode metadata, String name) {
        for (JsonNode field : metadata.path("objects").path(0).path("fields"))
            if (name.equals(field.path("name").asText())) return (ObjectNode) field;
        throw new AssertionError("metadata field missing " + name);
    }

    private String decodedCsv(String name) throws Exception {
        List<String> values = engine.lines(name + ".csv");
        assertEquals(1, values.size());
        return new String(Base64.getDecoder().decode(values.get(0)), StandardCharsets.UTF_8);
    }

    private void program(String name, ObjectNode control) throws Exception {
        Path file = Files.createTempFile(directory, "program-", ".json");
        Files.writeString(file, control.toString());
        engine.install(file, name + ".json");
        Path selected = Files.createTempFile(directory, "active-", ".txt");
        Files.writeString(selected, name);
        engine.install(selected, "active");
        active = name;
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(name + ".workspace"));
    }

    private static ObjectNode control() {
        return JSON.createObjectNode().put("part_bytes", 1024);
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
        assertFalse(output.contains(TableauPeer.SECRET), "access token leaked");
        assertFalse(output.contains(TableauPeer.JWT_TOKEN), "JWT token leaked");
        assertFalse(output.contains("private-provider-message"), "provider description leaked");
        assertFalse(engine.exists(s.name + ".invalid"), s.name);
    }

    private void assertRows(String name, List<JsonNode> wanted) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), expected = new HashMap<>();
        engine.workspace(name)
                .path("datasets")
                .path("fixtureDataset")
                .forEach(row -> actual.merge(row, 1, Integer::sum));
        for (JsonNode row : wanted) expected.merge(JSON.readTree(row.toString()), 1, Integer::sum);
        assertEquals(expected, actual, name);
    }

    private void selectIdentity(String name) throws Exception {
        if (name.equals("trusted") && !engine.exists("identity")) return;
        Path selected = Files.createTempFile(directory, "identity-", ".txt");
        Files.writeString(selected, name);
        engine.install(selected, "identity");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.lines("identity-ready").equals(List.of(name)));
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
                                TableauPeer.PASSWORD,
                                "-keypass",
                                TableauPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, TableauPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/tableau-peer/" + name + ".pem";
    }

    /**
     * Builds complete option objects and named FakeSource values for the actual engine.
     *
     * <p>Optional keys stay absent, rather than being represented by invalid standalone
     * substitutions.
     */
    private static final class Settings {
        final String name;
        String operation = "APPEND", trust = TableauIT.trust, config = "/tableau.conf";
        String fields = "{\"id\":\"string\",\"body\":\"string\",\"nullable\":\"string\"}";
        List<JsonNode> rows = new ArrayList<>();
        ObjectNode metadata;
        boolean noMetadata, jwt, timestampAlias, random;
        Long expected;
        String dataflow;
        int parts = 1024,
                maxBytes = 1048576,
                request = 5000,
                process = 30000,
                attempts = 1,
                count = 1,
                splits = 1,
                interval;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        String[] variables() throws Exception {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_name", "FakeSource")
                            .put("result_table_name", "source_rows")
                            .put("row.num", random ? count : rows.size())
                            .put("split.num", splits)
                            .put("split.read-interval", interval);
            source.putObject("schema").set("fields", JSON.readTree(fields));
            if (!random) {
                ArrayNode data = source.putArray("rows");
                rows.forEach(data::add);
            }
            ObjectNode sink =
                    JSON.createObjectNode()
                            .put("plugin_name", "TableauCRM")
                            .put("source_table_name", "source_rows")
                            .put("instance_url", "https://" + TableauPeer.HOST)
                            .put("dataset_alias", "fixtureDataset")
                            .put("dataset_container", "fixtureApp")
                            .put("operation", operation)
                            .put("trust_certificate", trust)
                            .put("part_bytes", parts)
                            .put("max_upload_bytes", maxBytes)
                            .put("request_timeout_ms", request)
                            .put("process_timeout_ms", process)
                            .put("poll_interval_ms", 100)
                            .put("read_attempts", attempts)
                            .put("append_timestamp_to_alias", timestampAlias);
            if (jwt)
                sink.put("auth_mode", "JWT_BEARER")
                        .put("client_id", "fixtureClient")
                        .put("username", "fixture@example.test")
                        .put("private_key_file", "/tmp/tableau-peer/jwt-private.pem");
            else sink.put("token", TableauPeer.SECRET);
            if (expected != null) sink.put("expected_rows", expected);
            if (dataflow != null) sink.put("dataflow_id", dataflow);
            if (!noMetadata)
                sink.put(
                        "metadata_json",
                        (metadata == null
                                        ? metadata(
                                                fields,
                                                operation.equals("UPSERT")
                                                        || operation.equals("DELETE"))
                                        : metadata)
                                .toString());
            return new String[] {"api.source=" + source, "api.sink=" + sink};
        }
    }

    private static ObjectNode metadata(String fields, boolean unique) throws Exception {
        SeaTunnelRowType schema =
                CatalogTableUtil.buildWithConfig(
                                "fixture",
                                ReadonlyConfig.fromConfig(
                                        ConfigFactory.parseString("schema.fields=" + fields)))
                        .getTableSchema()
                        .toPhysicalRowDataType();
        ObjectNode metadata = JSON.createObjectNode();
        ObjectNode object = metadata.putArray("objects").addObject();
        object.put("connector", "Fixture")
                .put("fullyQualifiedName", "Fixture.Record")
                .put("label", "Fixture")
                .put("name", "Record");
        ArrayNode columns = object.putArray("fields");
        for (String name : schema.getFieldNames()) {
            ObjectNode field =
                    columns.addObject()
                            .put("name", name)
                            .put("fullyQualifiedName", "Fixture.Record." + name)
                            .put("label", name)
                            .put("type", "Text")
                            .put("precision", 32000);
            if (unique && name.equals("id")) field.put("isUniqueId", true);
        }
        return metadata;
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/tableau-peer";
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
            container.withExtraHost(TableauPeer.HOST, "127.0.0.1");
            container.withExtraHost(TableauPeer.LOGIN, "127.0.0.1");
            container.withExtraHost("tableau-trap.invalid", "127.0.0.1");
            for (String name :
                    List.of(
                            "trusted.p12",
                            "wrong-name.p12",
                            "trusted.pem",
                            "untrusted.pem",
                            "wrong-name.pem",
                            "jwt-private.pem",
                            "jwt-public.der")) {
                container.withCopyFileToContainer(
                        MountableFile.forHostPath(fixtures.resolve(name)), PEER + "/" + name);
            }
            try {
                stage(container, TableauPeer.class);
                stage(container, TableauRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java tenant fixture", failure);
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
                    TableauPeer.class.getName(),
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
                    TableauRecoveryProbe.class.getName(),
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

        private JsonNode workspace(String name) throws Exception {
            if (!exists(name + ".workspace"))
                return JSON.readTree("{\"headers\":[],\"datasets\":{\"fixtureDataset\":[]}}");
            Container.ExecResult result =
                    server.execInContainer("cat", PEER + "/" + name + ".workspace");
            success(result);
            return JSON.readTree(result.getStdout());
        }

        private long sinkCount(String id) throws Exception {
            URI uri =
                    new URI(
                            "http",
                            null,
                            server.getHost(),
                            server.getMappedPort(8080),
                            "/job-info/" + id,
                            null,
                            null);
            HttpResponse<String> result =
                    checkpoints.send(
                            HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).build(),
                            BodyHandlers.ofString());
            return result.statusCode() == 200
                    ? JSON.readTree(result.body()).path("metrics").path("SinkWriteCount").asLong()
                    : 0;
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
