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

package org.apache.seatunnel.e2e.connector.sqlserver.changetracking;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtReplayProbe;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;
import org.apache.seatunnel.e2e.common.util.DependencyJar;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MSSQLServerContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.utility.MountableFile;

import com.microsoft.sqlserver.jdbc.SQLServerDataSource;
import com.microsoft.sqlserver.jdbc.SQLServerDriver;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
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
 * Exercises native Change Tracking through a real SQL Server and the Java 11 Zeta engine.
 *
 * <p>Database writes happen only in disposable fixture databases and persisted sink rows are
 * compared with independent JDBC observations.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class SqlServerChangeTrackingIT extends TestSuiteBase {
    private static final String HOST = "sqlct-server";
    private static final String PASSWORD = "CtTest!SyntheticPassw0rd";
    private static final String DEFAULT_TABLE = "change_feed";
    private static final String OWNER = "sa";
    private static final ObjectMapper JSON =
            new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private final ExecutorService jobs = Executors.newCachedThreadPool();
    private Network network;
    private MSSQLServerContainer<?> sqlServer;
    private Engine engine;

    @BeforeAll
    void startsOwnedDatabaseAndEngine() throws Exception {
        network = Network.newNetwork();
        sqlServer =
                new MSSQLServerContainer<>("mcr.microsoft.com/mssql/server:2019-latest")
                        .acceptLicense()
                        .withPassword(PASSWORD)
                        .withEnv("MSSQL_PID", "Developer")
                        .withNetwork(network)
                        .withNetworkAliases(HOST);
        sqlServer.start();
        engine = new Engine(network);
        engine.startUp();
    }

    @AfterAll
    void stopsOwnedDatabaseAndEngine() throws Exception {
        try {
            if (engine != null) {
                engine.tearDown();
            }
        } finally {
            try {
                if (sqlServer != null) {
                    sqlServer.stop();
                }
            } finally {
                jobs.shutdownNow();
                if (network != null) {
                    network.close();
                }
            }
        }
    }

    @Test
    void readsExactInsertUpdateDeleteRowsAndBinaryChangeMetadata() throws Exception {
        Settings settings = database("joined", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "BIGINT", true);
        update(
                settings.database,
                "INSERT INTO dbo.change_feed (id,label,amount,payload,recorded,flag,marker) VALUES"
                        + " (10,N'before',19.125,0xff,'2024-01-01T00:00:00.0000001',1,1),"
                        + " (20,N'delete-me',28.125,0x55,NULL,0,2)");
        settings.version = version(settings.database);
        transaction(
                settings.database,
                "WITH CHANGE_TRACKING_CONTEXT (0x00A1FEFF) UPDATE dbo.change_feed SET label=N'after 雪' WHERE id=10",
                "WITH CHANGE_TRACKING_CONTEXT (0x7011) DELETE dbo.change_feed WHERE id=20",
                "INSERT INTO dbo.change_feed (id,label,amount,payload,recorded,flag,marker) VALUES"
                        + " (30,N'insert 旅',1234567890123456789012345678.1234567890,"
                        + "0x00FF7F,'2024-02-03T04:05:06.1234567',0,9)");
        long changed = version(settings.database);
        settings.size = 2;

        Map<String, JsonNode> actual = indexed(runSuccess(settings));
        assertEquals(Set.of("10", "20", "30"), actual.keySet());
        assertChange(actual.get("10"), "U", changed);
        assertChange(actual.get("20"), "D", changed);
        assertChange(actual.get("30"), "I", changed);
        assertEquals("after 雪", actual.get("10").path("label").textValue());
        assertEquals(
                new BigDecimal("19.125"),
                actual.get("10").path("amount").decimalValue().stripTrailingZeros());
        assertEquals("AKH+/w==", actual.get("10").path("SYS_CHANGE_CONTEXT").textValue());
        assertEquals("cBE=", actual.get("20").path("SYS_CHANGE_CONTEXT").textValue());
        assertEquals("insert 旅", actual.get("30").path("label").textValue());
        assertEquals(
                new BigDecimal("1234567890123456789012345678.123456789"),
                actual.get("30").path("amount").decimalValue().stripTrailingZeros());
        assertEquals("AP9/", actual.get("30").path("payload").textValue());
        assertEquals("2024-02-03T04:05:06.1234567", actual.get("30").path("recorded").textValue());
        assertFalse(actual.get("30").path("flag").asBoolean());
        for (String field : List.of("label", "amount", "payload", "flag", "recorded", "marker")) {
            assertTrue(actual.get("20").path(field).isNull(), field);
        }
        assertNativeMask(settings, actual, "label");
    }

    @Test
    void supportsCtOnlyWithOnlyTheNativeKeyColumnPermission() throws Exception {
        Settings restricted = database("ct_only", true);
        table(restricted.database, "dbo", DEFAULT_TABLE, "TINYINT", false);
        restricted.version = version(restricted.database);
        update(
                restricted.database,
                "INSERT INTO dbo.change_feed (id,label,marker) VALUES (255,N'private payload',1)");
        update("master", "CREATE LOGIN [ct_fixture] WITH PASSWORD='CtFixture!NoRealSecret2026'");
        update(
                restricted.database,
                "CREATE USER [ct_fixture] FOR LOGIN [ct_fixture]",
                "GRANT VIEW CHANGE TRACKING ON OBJECT::dbo.change_feed TO [ct_fixture]",
                "GRANT SELECT ON OBJECT::dbo.change_feed (id) TO [ct_fixture]");
        restricted.username = "ct_fixture";
        restricted.password = "CtFixture!NoRealSecret2026";
        restricted.includeCurrent = false;

        List<JsonNode> rows = runSuccess(restricted);
        assertEquals(1, rows.size());
        JsonNode row = rows.get(0);
        Set<String> fields = new HashSet<>();
        row.fieldNames().forEachRemaining(fields::add);
        assertEquals(
                Set.of(
                        "id",
                        "SYS_CHANGE_VERSION",
                        "SYS_CHANGE_CREATION_VERSION",
                        "SYS_CHANGE_OPERATION",
                        "SYS_CHANGE_COLUMNS",
                        "SYS_CHANGE_CONTEXT"),
                fields);
        assertEquals(255, row.path("id").asInt());
        assertChange(row, "I", version(restricted.database));
        assertTrue(row.path("SYS_CHANGE_COLUMNS").isNull());
        assertFalse(row.toString().contains("private payload"));
    }

    @Test
    void appliesGroupedPatternsExclusionsIndependentBaselinesAndQuotedIdentifiers()
            throws Exception {
        Settings settings = database("groups", true);
        update(settings.database, "CREATE SCHEMA [other]");
        table(settings.database, "dbo", "feed_accept", "INT", true);
        table(settings.database, "dbo", "feed_excluded", "INT", true);
        table(settings.database, "other", "feed]quoted", "INT", true);
        settings.version = version(settings.database);
        update(
                settings.database,
                "INSERT INTO dbo.feed_accept (id,label) VALUES (11,N'a')",
                "INSERT INTO dbo.feed_excluded (id,label) VALUES (22,N'ignore')");
        settings.version2 = version(settings.database);
        update(settings.database, "INSERT INTO [other].[feed]]quoted] (id,label) VALUES (33,N'b')");

        settings.table = "feed%";
        settings.exclude = "feed_excluded";
        settings.schema2 = "other";
        settings.table2 = "feed%";
        settings.schema3 = "dbo";
        settings.table3 = "feed_accept";
        settings.version3 = settings.version;
        settings.order = "alphabetical";
        settings.config = "/sqlserver-ct-grouped.conf";

        Map<String, JsonNode> rows = indexed(runSuccess(settings));
        assertEquals(Set.of("11", "33"), rows.keySet());
        assertEquals("a", rows.get("11").path("label").asText());
        assertEquals("b", rows.get("33").path("label").asText());
        assertTrue(rows.get("11").path("SYS_CHANGE_VERSION").asLong() <= settings.version2);
        assertTrue(rows.get("33").path("SYS_CHANGE_VERSION").asLong() > settings.version2);

        settings.output = "overlap";
        settings.version3++;
        fails(settings, "conflicting initial_version");
    }

    @Test
    void keepsEverySameVersionKeyAcrossThirtyTwoRowPages() throws Exception {
        Settings settings = database("same_version", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "BIGINT", false);
        settings.size = 32;
        settings.version = version(settings.database);
        List<String> tuples = new ArrayList<>();
        tuples.add("(-9223372036854775808,N'low')");
        for (int index = 1; index < 32; index++) {
            tuples.add("(" + index + ",N'row " + index + "')");
        }
        tuples.add("(9223372036854775807,N'high')");
        update(
                settings.database,
                "INSERT INTO dbo.change_feed (id,label) VALUES " + String.join(",", tuples));
        long upper = version(settings.database);

        Map<String, JsonNode> rows = indexed(runSuccess(settings));
        assertEquals(33, rows.size());
        assertEquals("low", rows.get("-9223372036854775808").path("label").asText());
        assertEquals("high", rows.get("9223372036854775807").path("label").asText());
        for (int index = 1; index < 32; index++) {
            assertEquals("row " + index, rows.get(Integer.toString(index)).path("label").asText());
        }
        rows.values().forEach(row -> assertChange(row, "I", upper));
    }

    @Test
    void preservesDecimalPrimaryKeysAndPageSizeOne() throws Exception {
        Settings settings = database("decimal_key", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "DECIMAL(38, 10)", false);
        settings.size = 1;
        settings.version = version(settings.database);
        update(
                settings.database,
                "INSERT INTO dbo.change_feed (id,label) VALUES "
                        + "(-9999999999999999999999999999.1234567890,N'negative'),"
                        + "(0.0000000001,N'small'),(9999999999999999999999999999.1234567890,N'positive')");
        Map<String, JsonNode> rows = indexed(runSuccess(settings));
        assertEquals(
                Set.of(
                        "-9999999999999999999999999999.123456789",
                        "0.0000000001",
                        "9999999999999999999999999999.123456789"),
                rows.keySet());
        assertEquals("small", rows.get("0.0000000001").path("label").asText());
    }

    @Test
    void boundsBufferedPageBytesWithoutSkippingItsRemainingKeys() throws Exception {
        Settings settings = database("byte_pages", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", false);
        settings.size = 100;
        settings.rowBytes = 1024;
        settings.pageBytes = 1024;
        settings.version = version(settings.database);
        String payload = "雪".repeat(310);
        update(
                settings.database,
                "INSERT INTO dbo.change_feed (id,label) VALUES "
                        + "(1,N'"
                        + payload
                        + "'),(2,N'"
                        + payload
                        + "'),(3,N'"
                        + payload
                        + "')");
        Map<String, JsonNode> rows = indexed(runSuccess(settings));
        assertEquals(Set.of("1", "2", "3"), rows.keySet());
        rows.values().forEach(row -> assertEquals(payload, row.path("label").asText()));
    }

    @Test
    void failsBeforeEmittingAnOversizedCurrentValueAndReadsTheSameChangeInCtOnlyMode()
            throws Exception {
        Settings settings = database("oversize", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", false);
        settings.version = version(settings.database);
        settings.rowBytes = 1024;
        settings.pageBytes = 1024;
        update(
                settings.database,
                "INSERT INTO dbo.change_feed (id,label) VALUES (1,N'" + "雪".repeat(600) + "')");
        fails(settings, "row exceeds max_row_bytes");
        settings.output = "oversize-ct-only";
        settings.includeCurrent = false;
        List<JsonNode> rows = runSuccess(settings);
        assertEquals(1, rows.size());
        assertEquals(1, rows.get(0).path("id").asInt());
        assertFalse(rows.get(0).has("label"));
    }

    @Test
    void failsOnExpiredAndFutureVersionsAndHonorsAnExactMinimum() throws Exception {
        Settings settings = database("retention", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", true);
        long previous = version(settings.database);
        update(
                settings.database,
                "INSERT INTO dbo.change_feed (id,label) VALUES (1,N'old')",
                "TRUNCATE TABLE dbo.change_feed");
        long min =
                scalar(
                        settings.database,
                        "SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('dbo.change_feed'))");
        assertTrue(min > previous);
        settings.version = previous;
        fails(settings, "below the minimum valid Change Tracking version");

        settings.output = "future-version";
        settings.version = version(settings.database) + 100L;
        fails(settings, "exceeds the database's current Change Tracking version");

        settings.output = "minimum-version";
        settings.version = min;
        update(settings.database, "INSERT INTO dbo.change_feed (id,label) VALUES (2,N'new')");
        List<JsonNode> rows = runSuccess(settings);
        assertEquals(1, rows.size());
        assertEquals("2", rows.get(0).path("id").asText());
        assertEquals("new", rows.get(0).path("label").asText());
    }

    @Test
    void requiresSnapshotAndAnEnabledTableWithSingleNumericKey() throws Exception {
        Settings withoutSnapshot = database("no_snapshot", false);
        table(withoutSnapshot.database, "dbo", DEFAULT_TABLE, "INT", false);
        fails(withoutSnapshot, "require ALLOW_SNAPSHOT_ISOLATION ON");

        Settings disabled = database("disabled_table", true);
        update(disabled.database, "CREATE TABLE dbo.change_feed (id INT NOT NULL PRIMARY KEY)");
        fails(disabled, "no enabled tables matched");

        Settings stringKey = database("text_key", true);
        table(stringKey.database, "dbo", DEFAULT_TABLE, "NVARCHAR(32)", false);
        fails(stringKey, "single numeric primary key");

        Settings composite = database("composite", true);
        update(
                composite.database,
                "CREATE TABLE dbo.change_feed (id INT NOT NULL, seq INT NOT NULL,"
                        + " PRIMARY KEY (id,seq))",
                "ALTER TABLE dbo.change_feed ENABLE CHANGE_TRACKING");
        fails(composite, "single numeric primary key");
    }

    @Test
    void usesAuthenticatedEncryptedDriverConnectionsAndSanitizesFailures() throws Exception {
        Settings settings = database("encrypted", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", false);

        settings.trust = false;
        fails(settings, "metadata discovery failed");
        settings.trust = true;
        settings.output = "wrong-login";
        settings.password = "Synthetic!IntentionalWrongPassword";
        fails(settings, "metadata discovery failed");
    }

    @Test
    void rejectsInvalidScopeAndParallelismBeforeAnySourcePublication() throws Exception {
        Settings settings = database("config", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", false);
        settings.parallelism = 2;
        fails(settings, "source parallelism must be 1");

        settings.parallelism = 1;
        settings.version = -2;
        settings.output = "invalid-initial";
        fails(settings, "initial_version must be -1");

        settings.version = -1;
        settings.output = "invalid-regex";
        settings.exclude = "[";
        fails(settings, "exclude_pattern is not a valid regular expression");
    }

    @Test
    void startsFutureOnlyAtDiscoveryAndCancelsAnActualStreamingJob() throws Exception {
        Settings settings = database("future_only", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", true);
        update(
                settings.database,
                "INSERT INTO dbo.change_feed (id,label) VALUES (1,N'historical')");
        settings.once = false;
        settings.version = -1;
        String job = jobId();
        Future<Container.ExecResult> running = start(settings, job, false);
        try {
            awaitRunning(job);
            assertEquals(List.of(), engine.rows(settings.output));
            update(
                    settings.database,
                    "INSERT INTO dbo.change_feed (id,label) VALUES (2,N'after start')");
            awaitRows(settings, 1);
            Map<String, JsonNode> rows = indexed(engine.rows(settings.output));
            assertEquals(Set.of("2"), rows.keySet());
            assertEquals("after start", rows.get("2").path("label").asText());
        } finally {
            cancel(job, running);
        }
    }

    @Test
    void resumesARealSavepointFromTheCompletedWatermarkWithoutReplayingAnIdleCycle()
            throws Exception {
        Settings settings = database("savepoint", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", true);
        settings.version = version(settings.database);
        settings.once = false;
        settings.pollInterval = 2000;
        update(settings.database, "INSERT INTO dbo.change_feed (id,label) VALUES (1,N'first')");
        String job = jobId();
        Future<Container.ExecResult> process = start(settings, job, false);
        try {
            awaitRows(settings, 1);
            // An extra successful checkpoint with no writes captures the completed source
            // watermark.
            long checkpoint = engine.getCompletedCheckpointCount(job);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.getCompletedCheckpointCount(job) > checkpoint);
            success(engine.savepointJob(job));
            process.get(30, TimeUnit.SECONDS);
        } finally {
            cancel(job, process);
        }
        update(
                settings.database,
                "INSERT INTO dbo.change_feed (id,label) VALUES (2,N'after restore')");
        Future<Container.ExecResult> restored = start(settings, job, true);
        try {
            awaitRows(settings, 2);
            Map<String, JsonNode> rows = indexed(engine.rows(settings.output));
            assertEquals(Set.of("1", "2"), rows.keySet());
            assertEquals("after restore", rows.get("2").path("label").asText());
        } finally {
            cancel(job, restored);
        }
    }

    @Test
    void rejectsRestoringARealSavepointWithADifferentDatabaseGeneration() throws Exception {
        Settings settings = database("generation", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", false);
        settings.once = false;
        settings.generation = "first";
        String job = jobId();
        Future<Container.ExecResult> process = start(settings, job, false);
        try {
            awaitRunning(job);
            success(engine.savepointJob(job));
            process.get(30, TimeUnit.SECONDS);
        } finally {
            cancel(job, process);
        }
        settings.generation = "later";
        Container.ExecResult result = engine.restoreJob(settings.config, job, settings.vars());
        assertFailure(result, "scope or catalog changed");
        assertEquals(List.of(), engine.rows(settings.output));
    }

    @Test
    void restoresCompletedBoundedSourceWithoutReadingLaterChanges() throws Exception {
        Settings settings = database("terminal", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", false);
        settings.version = version(settings.database);
        settings.config = "/sqlserver-ct-terminal.conf";
        update(settings.database, "INSERT INTO dbo.change_feed (id,label) VALUES (1,N'before')");
        String job = jobId();
        Future<Container.ExecResult> process = start(settings, job, false);
        try {
            awaitRows(settings, 1);
            success(engine.savepointJob(job));
            process.get(30, TimeUnit.SECONDS);
        } finally {
            cancel(job, process);
        }
        update(settings.database, "INSERT INTO dbo.change_feed (id,label) VALUES (2,N'later')");
        Future<Container.ExecResult> replay = start(settings, job, true);
        try {
            awaitRunning(job);
            long count = engine.completedAcrossPipelines(job);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(job) > count);
            Map<String, JsonNode> rows = indexed(engine.rows(settings.output));
            assertEquals(Set.of("1"), rows.keySet());
            assertEquals("before", rows.get("1").path("label").asText());
        } finally {
            cancel(job, replay);
        }
    }

    @Test
    void failsWhenTheTrackedSchemaChangesAfterPlanning() throws Exception {
        Settings settings = database("schema_drift", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", false);
        settings.once = false;
        settings.pollInterval = 2500;
        settings.version = version(settings.database);
        update(settings.database, "INSERT INTO dbo.change_feed (id,label) VALUES (1,N'first')");
        String job = jobId();
        Future<Container.ExecResult> process = start(settings, job, false);
        try {
            awaitRows(settings, 1);
            update(settings.database, "ALTER TABLE dbo.change_feed ADD new_column int NULL");
            assertFailure(process.get(45, TimeUnit.SECONDS), "schema changed");
            assertEquals(Set.of("1"), indexed(engine.rows(settings.output)).keySet());
        } finally {
            cancel(job, process);
        }
    }

    @Test
    void verifiesPackagedPartialSnapshotReplayAndConcurrentWritesAgainstSqlServer()
            throws Exception {
        Settings settings = database("packed_replay", true);
        table(settings.database, "dbo", DEFAULT_TABLE, "INT", true);
        List<String> values = new ArrayList<>();
        for (int id = 1; id <= 33; id++) {
            values.add("(" + id + ",N'baseline',0)");
        }
        update(
                settings.database,
                "INSERT INTO dbo.change_feed (id,label,marker) VALUES " + String.join(",", values));
        settings.version = version(settings.database);
        update(settings.database, "UPDATE dbo.change_feed SET label=N'version one'");
        long captured = version(settings.database);
        success(engine.probe(settings, captured));
    }

    private void assertNativeMask(Settings settings, Map<String, JsonNode> rows, String column)
            throws Exception {
        try (Connection connection = connection(settings.database);
                PreparedStatement select =
                        connection.prepareStatement(
                                "SELECT C.id,C.SYS_CHANGE_COLUMNS,CHANGE_TRACKING_IS_COLUMN_IN_MASK("
                                        + "COLUMNPROPERTY(OBJECT_ID('dbo.change_feed'), ?, 'ColumnId'),C.SYS_CHANGE_COLUMNS)"
                                        + " FROM CHANGETABLE(CHANGES dbo.change_feed, ?) AS C WHERE C.id=10")) {
            select.setString(1, column);
            select.setLong(2, settings.version);
            try (ResultSet row = select.executeQuery()) {
                assertTrue(row.next());
                assertEquals(
                        Base64.getEncoder().encodeToString(row.getBytes(2)),
                        rows.get("10").path("SYS_CHANGE_COLUMNS").asText());
                assertEquals(1, row.getInt(3));
                assertFalse(row.next());
            }
        }
    }

    private static void assertChange(JsonNode row, String operation, long version) {
        assertEquals(operation, row.path("SYS_CHANGE_OPERATION").asText());
        assertEquals(version, row.path("SYS_CHANGE_VERSION").asLong());
        if (!operation.equals("U")) {
            assertTrue(row.path("SYS_CHANGE_COLUMNS").isNull());
        }
    }

    private static Map<String, JsonNode> indexed(List<JsonNode> rows) {
        Map<String, JsonNode> byId = new HashMap<>();
        for (JsonNode row : rows) {
            String id =
                    row.path("id").isNumber()
                            ? row.path("id").decimalValue().stripTrailingZeros().toPlainString()
                            : row.path("id").asText();
            assertEquals(null, byId.put(id, row), "duplicate ID " + id);
        }
        return byId;
    }

    private void awaitRunning(String id) {
        Awaitility.await()
                .atMost(35, TimeUnit.SECONDS)
                .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
    }

    private void awaitRows(Settings settings, int expected) {
        Awaitility.await()
                .atMost(40, TimeUnit.SECONDS)
                .untilAsserted(() -> assertEquals(expected, engine.rows(settings.output).size()));
    }

    private Future<Container.ExecResult> start(Settings settings, String id, boolean restore) {
        return jobs.submit(
                () ->
                        restore
                                ? engine.restoreJob(settings.config, id, settings.vars())
                                : engine.executeJob(settings.config, id, settings.vars()));
    }

    private void cancel(String id, Future<Container.ExecResult> running) throws Exception {
        if (!running.isDone()) {
            success(engine.cancelJob(id));
        }
        running.get(30, TimeUnit.SECONDS);
    }

    private Settings database(String name, boolean snapshot) throws SQLException {
        String db = "ct_" + name;
        update(
                "master",
                "CREATE DATABASE [" + db + "]",
                "ALTER DATABASE ["
                        + db
                        + "] SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = OFF)");
        if (snapshot) {
            update("master", "ALTER DATABASE [" + db + "] SET ALLOW_SNAPSHOT_ISOLATION ON");
        }
        return new Settings(db, name);
    }

    private void table(String db, String schema, String name, String key, boolean mask)
            throws SQLException {
        String table = "[" + schema + "].[" + name.replace("]", "]]") + "]";
        update(
                db,
                "CREATE TABLE "
                        + table
                        + " (id "
                        + key
                        + " NOT NULL PRIMARY KEY, label NVARCHAR(MAX), amount DECIMAL(38,10),"
                        + " payload VARBINARY(MAX), recorded DATETIME2(7), flag BIT, marker INT)",
                "ALTER TABLE "
                        + table
                        + " ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = "
                        + (mask ? "ON" : "OFF")
                        + ")");
    }

    private long version(String database) throws SQLException {
        return scalar(database, "SELECT CHANGE_TRACKING_CURRENT_VERSION()");
    }

    private long scalar(String database, String sql) throws SQLException {
        try (Connection connection = connection(database);
                Statement statement = connection.createStatement();
                ResultSet row = statement.executeQuery(sql)) {
            assertTrue(row.next());
            long result = row.getLong(1);
            assertFalse(row.wasNull());
            return result;
        }
    }

    private void update(String database, String... sql) throws SQLException {
        try (Connection connection = connection(database);
                Statement statement = connection.createStatement()) {
            for (String query : sql) {
                statement.execute(query);
            }
        }
    }

    private void transaction(String database, String... sql) throws SQLException {
        try (Connection connection = connection(database);
                Statement statement = connection.createStatement()) {
            connection.setAutoCommit(false);
            for (String query : sql) {
                statement.executeUpdate(query);
            }
            connection.commit();
        }
    }

    private Connection connection(String name) throws SQLException {
        SQLServerDataSource server = new SQLServerDataSource();
        server.setServerName(sqlServer.getHost());
        server.setPortNumber(sqlServer.getMappedPort(1433));
        server.setDatabaseName(name);
        server.setEncrypt(true);
        server.setTrustServerCertificate(true);
        return server.getConnection(OWNER, PASSWORD);
    }

    private List<JsonNode> runSuccess(Settings settings) throws Exception {
        success(engine.executeJob(settings.config, jobId(), settings.vars()));
        return engine.rows(settings.output);
    }

    private void fails(Settings settings, String marker) throws Exception {
        assertFailure(engine.executeJob(settings.config, jobId(), settings.vars()), marker);
        assertEquals(List.of(), engine.rows(settings.output));
    }

    private static void assertFailure(Container.ExecResult result, String marker) {
        String logs = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), logs);
        assertTrue(logs.contains(marker), logs);
        assertFalse(logs.contains(PASSWORD), "synthetic fixture password leaked");
        assertFalse(
                logs.contains("Synthetic!IntentionalWrongPassword"),
                "synthetic failed password leaked");
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static String jobId() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    /**
     * Sets the fixture release, table selection and budgets for one engine job.
     *
     * <p>Only the job's own database is used even when settings are reused for recovery.
     */
    private static final class Settings {
        final String database;
        String output;
        int size = 256;
        int parallelism = 1;
        int rowBytes = 1048576;
        int pageBytes = 8388608;
        int queryTimeout = 30;
        int snapshotTimeout = 180000;
        int pollInterval = 250;
        long version = -1, version2 = -1, version3 = -1;
        boolean includeCurrent = true, once = true, trust = true;
        String table = DEFAULT_TABLE, schema = "dbo", exclude = "", generation = "fixture-one";
        String table2 = DEFAULT_TABLE, schema2 = "other", table3 = DEFAULT_TABLE, schema3 = "dbo";
        String order = "catalog",
                config = "/sqlserver-ct.conf",
                username = OWNER,
                password = PASSWORD;

        Settings(String database, String output) {
            this.database = database;
            this.output = output;
        }

        String[] vars() {
            return new String[] {
                "ct.database=" + database,
                "ct.output=" + output,
                "ct.username=" + username,
                "ct.password=" + password,
                "ct.trust=" + trust,
                "ct.include_current=" + includeCurrent,
                "ct.once=" + once,
                "ct.mode=" + (once ? "BATCH" : "STREAMING"),
                "ct.parallelism=" + parallelism,
                "ct.order=" + order,
                "ct.generation=" + generation,
                "ct.size=" + size,
                "ct.row_bytes=" + rowBytes,
                "ct.page_bytes=" + pageBytes,
                "ct.query_timeout=" + queryTimeout,
                "ct.snapshot_timeout=" + snapshotTimeout,
                "ct.poll_interval=" + pollInterval,
                "ct.version=" + version,
                "ct.schema=" + schema,
                "ct.table=" + table,
                "ct.exclude=" + exclude,
                "ct.version2=" + version2,
                "ct.schema2=" + schema2,
                "ct.table2=" + table2,
                "ct.version3=" + version3,
                "ct.schema3=" + schema3,
                "ct.table3=" + table3
            };
        }
    }

    /**
     * Runs the packaged product and the SQL Server driver on the real Zeta class-loading path.
     *
     * <p>The same driver is staged for both plan creation and the reading task.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String DRIVER_DIR =
                "/tmp/seatunnel/plugins/SqlServerChangeTracking/lib";
        private static final String PROBE = "/tmp/sqlct-probe";
        private final Network network;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        Engine(Network network) {
            this.network = network;
        }

        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            container.withNetwork(network);
            DependencyJar.of(SQLServerDriver.class).addTo(container, DRIVER_DIR);
            try {
                Class<?> probe = SqlServerCtReplayProbe.class;
                Path folder = Path.of(probe.getResource("").toURI());
                try (DirectoryStream<Path> files =
                        Files.newDirectoryStream(folder, probe.getSimpleName() + "*.class")) {
                    for (Path file : files) {
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(file),
                                PROBE
                                        + "/"
                                        + probe.getPackage().getName().replace('.', '/')
                                        + "/"
                                        + file.getFileName());
                    }
                }
            } catch (URISyntaxException failure) {
                throw new IOException("Cannot stage the Java SQL Server fixture", failure);
            }
        }

        @Override
        protected Container.ExecResult executeCommand(
                GenericContainer<?> container, List<String> args)
                throws IOException, InterruptedException {
            return container.execInContainer(args.toArray(new String[0]));
        }

        Container.ExecResult probe(Settings settings, long upper) throws Exception {
            ContainerUtil.copyAllConnectorJarToContainer(
                    server,
                    getConnectorModulePath(),
                    getConnectorNamePrefix(),
                    getConnectorType(),
                    SEATUNNEL_HOME);
            return server.execInContainer(
                    "java",
                    "-cp",
                    PROBE
                            + ":/tmp/seatunnel/lib/*:/tmp/seatunnel/connectors/*:"
                            + DRIVER_DIR
                            + "/*",
                    SqlServerCtReplayProbe.class.getName(),
                    HOST,
                    settings.database,
                    OWNER,
                    PASSWORD,
                    Long.toString(settings.version),
                    Long.toString(upper));
        }

        long completedAcrossPipelines(String id) throws Exception {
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
                            HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                return 0;
            }
            long total = 0;
            for (JsonNode pipeline : JSON.readTree(response.body()).path("pipelines")) {
                total += pipeline.path("counts").path("completed").asLong();
            }
            return total;
        }

        List<JsonNode> rows(String name) throws Exception {
            String path = "/tmp/seatunnel_mnt/sqlct-" + name;
            Container.ExecResult result =
                    server.execInContainer(
                            "sh",
                            "-c",
                            "if [ -d "
                                    + path
                                    + " ]; then find "
                                    + path
                                    + " -type f -name 'receipt_*' -exec sh -c 'for f do cat \"$f\"; printf \"\\n\"; done' sh {} +; fi");
            success(result);
            List<JsonNode> rows = new ArrayList<>();
            for (String line : result.getStdout().split("\\R")) {
                if (!line.isBlank()) {
                    rows.add(JSON.readTree(line));
                }
            }
            return rows;
        }
    }
}
