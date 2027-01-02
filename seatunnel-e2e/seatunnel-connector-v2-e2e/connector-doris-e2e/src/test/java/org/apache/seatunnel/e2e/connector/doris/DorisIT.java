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

package org.apache.seatunnel.e2e.connector.doris;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.DefaultSinkWriterContext;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.doris.config.DorisSinkConfig;
import org.apache.seatunnel.connectors.doris.exception.DorisConnectorErrorCode;
import org.apache.seatunnel.connectors.doris.exception.DorisConnectorException;
import org.apache.seatunnel.connectors.doris.sink.writer.DorisSinkState;
import org.apache.seatunnel.connectors.doris.sink.writer.DorisSinkWriter;
import org.apache.seatunnel.connectors.doris.util.DorisCatalogUtil;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;

import lombok.extern.slf4j.Slf4j;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;

/**
 * Verifies Doris source and sink behavior through the existing engine containers and native tables.
 * Long-label jobs retain full-value checks; unique-key convergence is not event-cardinality proof.
 */
@Slf4j
public class DorisIT extends AbstractDorisIT {
    private static final String UNIQUE_TABLE = "doris_e2e_unique_table";
    private static final String DUPLICATE_TABLE = "doris_duplicate_table";
    private static final String sourceDB = "e2e_source";
    private static final String sinkDB = "e2e_sink";
    private static final String KEYWORD_COLUMN_TABLE = "doris_keyword_column_table";
    private static final String TZ_UNSET_TABLE = "doris_tz_unset";
    private static final String TZ_EXPLICIT_TABLE = "doris_tz_explicit";
    private static final OffsetDateTime TZ_SOURCE_VALUE =
            OffsetDateTime.parse("2025-09-28T02:54:08+08:00");
    private static final Pattern TIMESTAMP_TZ_WARNING =
            Pattern.compile(
                    Pattern.quote(
                                    "Doris sink table "
                                            + sinkDB
                                            + "."
                                            + TZ_UNSET_TABLE
                                            + " has TIMESTAMP_TZ columns [F_TS] and"
                                            + " 'sink.datetime-timezone' is not set. These values"
                                            + " are written as wall-clock time in the JVM default"
                                            + " zone ")
                            + "(\\S+)\\. ");
    private Connection conn;

    private Map<String, String> checkColumnTypeMap = null;

    private static final String INIT_UNIQUE_TABLE_DATA_SQL =
            "insert into "
                    + sourceDB
                    + "."
                    + UNIQUE_TABLE
                    + " (\n"
                    + "  F_ID,\n"
                    + "  F_INT,\n"
                    + "  F_BIGINT,\n"
                    + "  F_TINYINT,\n"
                    + "  F_SMALLINT,\n"
                    + "  F_DECIMAL,\n"
                    + "  F_LARGEINT,\n"
                    + "  F_BOOLEAN,\n"
                    + "  F_DOUBLE,\n"
                    + "  F_FLOAT,\n"
                    + "  F_CHAR,\n"
                    + "  F_VARCHAR_11,\n"
                    + "  F_STRING,\n"
                    + "  F_DATETIME_P,\n"
                    + "  F_DATETIME,\n"
                    + "  F_DATE,\n"
                    + "  MAP_VARCHAR_BOOLEAN,\n"
                    + "  MAP_CHAR_TINYINT,\n"
                    + "  MAP_STRING_SMALLINT,\n"
                    + "  MAP_INT_INT,\n"
                    + "  MAP_TINYINT_BIGINT,\n"
                    + "  MAP_SMALLINT_LARGEINT,\n"
                    + "  MAP_BIGINT_FLOAT,\n"
                    + "  MAP_LARGEINT_DOUBLE,\n"
                    + "  MAP_STRING_DECIMAL,\n"
                    + "  MAP_DECIMAL_DATE,\n"
                    + "  MAP_DATE_DATETIME,\n"
                    + "  MAP_DATETIME_CHAR,\n"
                    + "  MAP_CHAR_VARCHAR,\n"
                    + "  MAP_VARCHAR_STRING\n"
                    + ")values(\n"
                    + "\t?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?\n"
                    + ")";

    private static final String INIT_DUPLICATE_TABLE_DATA_SQL =
            "insert into "
                    + sourceDB
                    + "."
                    + DUPLICATE_TABLE
                    + " (\n"
                    + "  F_ID,\n"
                    + "  F_INT,\n"
                    + "  F_BIGINT,\n"
                    + "  F_TINYINT,\n"
                    + "  F_SMALLINT,\n"
                    + "  F_DECIMAL,\n"
                    + "  F_DECIMAL_V3,\n"
                    + "  F_LARGEINT,\n"
                    + "  F_BOOLEAN,\n"
                    + "  F_DOUBLE,\n"
                    + "  F_FLOAT,\n"
                    + "  F_CHAR,\n"
                    + "  F_VARCHAR_11,\n"
                    + "  F_STRING,\n"
                    + "  F_DATETIME_P,\n"
                    + "  F_DATETIME_V2,\n"
                    + "  F_DATETIME,\n"
                    + "  F_DATE,\n"
                    + "  F_DATE_V2,\n"
                    + "  F_JSON,\n"
                    + "  F_JSONB,\n"
                    + "  F_ARRAY_BOOLEAN,\n"
                    + "  F_ARRAY_BYTE,\n"
                    + "  F_ARRAY_SHOT,\n"
                    + "  F_ARRAY_INT,\n"
                    + "  F_ARRAY_BIGINT,\n"
                    + "  F_ARRAY_FLOAT,\n"
                    + "  F_ARRAY_DOUBLE,\n"
                    + "  F_ARRAY_STRING_CHAR,\n"
                    + "  F_ARRAY_STRING_VARCHAR,\n"
                    + "  F_ARRAY_STRING_LARGEINT,\n"
                    + "  F_ARRAY_STRING_STRING,\n"
                    + "  F_ARRAY_DECIMAL,\n"
                    + "  F_ARRAY_DATE,\n"
                    + "  F_ARRAY_DATETIME\n"
                    + ")values(\n"
                    + "\t?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?\n"
                    + ")";

    private final String DUPLICATE_TABLE_COLUMN_STRING =
            "F_ID, F_INT, F_BIGINT, F_TINYINT, F_SMALLINT, F_DECIMAL, F_DECIMAL_V3, F_LARGEINT, F_BOOLEAN, F_DOUBLE, F_FLOAT, F_CHAR, F_VARCHAR_11, F_STRING, F_DATETIME_P, F_DATETIME_V2, F_DATETIME, F_DATE, F_DATE_V2, F_JSON, F_JSONB, F_ARRAY_BOOLEAN, F_ARRAY_BYTE, F_ARRAY_SHOT, F_ARRAY_INT, F_ARRAY_BIGINT, F_ARRAY_FLOAT, F_ARRAY_DOUBLE, F_ARRAY_STRING_CHAR, F_ARRAY_STRING_VARCHAR, F_ARRAY_STRING_LARGEINT, F_ARRAY_STRING_STRING, F_ARRAY_DECIMAL, F_ARRAY_DATE, F_ARRAY_DATETIME";

    private final String UNIQUE_TABLE_COLUMN_STRING =
            "F_ID, F_INT, F_BIGINT, F_TINYINT, F_SMALLINT, F_DECIMAL, F_LARGEINT, F_BOOLEAN, F_DOUBLE, F_FLOAT, F_CHAR, F_VARCHAR_11, F_STRING, F_DATETIME_P, F_DATETIME, F_DATE, MAP_VARCHAR_BOOLEAN, MAP_CHAR_TINYINT, MAP_STRING_SMALLINT, MAP_INT_INT, MAP_TINYINT_BIGINT, MAP_SMALLINT_LARGEINT, MAP_BIGINT_FLOAT, MAP_LARGEINT_DOUBLE, MAP_STRING_DECIMAL, MAP_DECIMAL_DATE, MAP_DATE_DATETIME, MAP_DATETIME_CHAR, MAP_CHAR_VARCHAR, MAP_VARCHAR_STRING";

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.of(com.mysql.cj.jdbc.Driver.class)
                            .copyTo(container, "/tmp/seatunnel/plugins/jdbc/lib");

    /**
     * Writes CSV to Doris without a column separator and checks the complete target row.
     *
     * <p>The server uses the default tab separator. The fixture has two columns so a missing or
     * different delimiter cannot produce the expected result accidentally.
     */
    @TestTemplate
    public void testCsvUsesDefaultSeparator(TestContainer container)
            throws IOException, InterruptedException {
        initializeJdbcTable();
        String table = "doris_csv_default_separator";
        try {
            Container.ExecResult result =
                    container.executeJob("/fake_to_doris_csv_default_separator.conf");
            Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
            await().atMost(45, TimeUnit.SECONDS)
                    .ignoreExceptions()
                    .untilAsserted(
                            () -> {
                                try (Statement statement = conn.createStatement();
                                        ResultSet rows =
                                                statement.executeQuery(
                                                        "SELECT F_ID, F_MESSAGE FROM "
                                                                + sinkDB
                                                                + "."
                                                                + table)) {
                                    Assertions.assertTrue(rows.next());
                                    Assertions.assertEquals(7, rows.getInt("F_ID"));
                                    Assertions.assertEquals(
                                            "csv-fixture", rows.getString("F_MESSAGE"));
                                    Assertions.assertFalse(rows.next());
                                }
                            });
        } finally {
            dropTable(sinkDB, table);
        }
    }

    @TestTemplate
    public void testCustomSql(TestContainer container) throws IOException, InterruptedException {
        initializeJdbcTable();
        try {
            Container.ExecResult execResult =
                    container.executeJob("/doris_source_and_sink_with_custom_sql.conf");
            Assertions.assertEquals(0, execResult.getExitCode());
            // Doris publishes stream-load data asynchronously, so the loaded rows can still be
            // invisible the instant executeJob() returns. Poll until the count converges instead
            // of reading it once, which otherwise observes a transient under-count (e.g. only the
            // custom_sql seed row). The expected value is unchanged: exactly 101 (100 FakeSource
            // rows plus the single custom_sql INSERT into the unique-key table).
            await().atMost(60, TimeUnit.SECONDS)
                    .pollInterval(2, TimeUnit.SECONDS)
                    // tableCount() rethrows JDBC failures as RuntimeException, which untilAsserted
                    // does not retry by default (only AssertionError). Polling issues many count
                    // queries while Doris is under load, so ignore transient query failures and
                    // keep polling until the count itself converges or the timeout elapses.
                    .ignoreExceptions()
                    .untilAsserted(
                            () -> Assertions.assertEquals(101, tableCount(sinkDB, UNIQUE_TABLE)));
        } finally {
            // Always reset the shared table, even if the assertion above fails. This test is a
            // @TestTemplate that reruns against one long-lived Doris container for every engine
            // variant; leaving rows behind on failure poisons later variants with stale data
            // (they then observe ~201 rows), which is why the tail variants failed across many
            // unrelated PRs.
            clearUniqueTable();
        }
    }

    /**
     * Exercises long labels in both commit modes while comparing persisted rows with source values.
     * Single-row non-2PC batches exercise repeated labels rather than one final generated label.
     */
    @TestTemplate
    public void testDoris(TestContainer container) throws IOException, InterruptedException {
        initializeJdbcTable();
        batchInsertUniqueTableData();

        // Both jobs use long ASCII label prefixes; the non-2PC job also flushes every row.
        // Keep the existing full-value assertions so label repair cannot hide lost batches.
        Container.ExecResult execResult = container.executeJob("/doris_source_and_sink.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        checkSinkData();

        batchInsertUniqueTableData();
        Container.ExecResult execResult2 =
                container.executeJob("/doris_source_and_sink_2pc_false.conf");
        Assertions.assertEquals(0, execResult2.getExitCode());
        checkSinkData();

        batchInsertDuplicateTableData();
        Container.ExecResult execResult3 =
                container.executeJob("/doris_source_to_doris_sink_type_convertor.conf");
        Assertions.assertEquals(0, execResult3.getExitCode());
        checkAllTypeSinkData();
    }

    @TestTemplate
    public void testDorisCaseInsensitive(TestContainer container)
            throws IOException, InterruptedException {
        initializeJdbcTable();
        batchInsertUniqueTableData();

        // The conf names the source table in mixed case while the fixture is created
        // lowercase; case_sensitive = false must resolve the identifiers so the whole
        // source entry (config -> table map -> query plan) reads the lowercase table.
        Container.ExecResult execResult =
                container.executeJob("/doris_source_and_sink_case_insensitive.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        checkSinkData();
    }

    @TestTemplate
    public void testDorisDirectToBe(TestContainer container)
            throws IOException, InterruptedException {
        initializeJdbcTable();
        batchInsertUniqueTableData();

        Container.ExecResult execResult =
                container.executeJob("/doris_source_and_sink_direct_to_be.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        checkSinkData();
    }

    @TestTemplate
    public void testNoSchemaDoris(TestContainer container)
            throws IOException, InterruptedException {
        initializeJdbcTable();
        batchInsertUniqueTableData();
        Container.ExecResult execResult1 = container.executeJob("/doris_source_no_schema.conf");
        Assertions.assertEquals(0, execResult1.getExitCode());
        checkSinkData();
    }

    /**
     * A FE port that silently drops SYN packets must make source startup/planning fail within the
     * configured connect timeout instead of hanging the job. The catalog JDBC connection still uses
     * the reachable query port on the same host, so only the RestService request path is
     * black-holed: without the fix the job waits for the kernel SYN retries, with it the planning
     * failure propagates as REST_SERVICE_FAILED.
     */
    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "flink/spark failed reason not same")
    public void testSourceFailsFastWhenFeUnreachable(TestContainer container) throws Exception {
        initializeJdbcTable();
        String dorisPid = String.valueOf(this.container.getContainerInfo().getState().getPid());
        // The Doris image ships no iptables binary, so run the host's iptables inside the
        // container's network namespace: every packet the container receives traverses INPUT,
        // which turns the otherwise refused port 9999 into a silent SYN black hole.
        hostIptables(dorisPid, "-A");
        try {
            Container.ExecResult execResult =
                    Assertions.assertTimeoutPreemptively(
                            Duration.ofSeconds(60),
                            () -> container.executeJob("/doris_source_fe_unreachable.conf"));
            Assertions.assertNotEquals(0, execResult.getExitCode());
            Assertions.assertTrue(
                    execResult
                            .getStderr()
                            .contains(DorisConnectorErrorCode.REST_SERVICE_FAILED.getCode()),
                    "expected REST_SERVICE_FAILED in the job output:\n" + execResult.getStderr());
            Assertions.assertTrue(
                    execResult.getStderr().contains("connect timed out"),
                    "expected the configured connect timeout to fire:\n" + execResult.getStderr());
        } finally {
            hostIptables(dorisPid, "-D");
        }
    }

    @TestTemplate
    public void testReadKeywordColumns(TestContainer container)
            throws IOException, InterruptedException, SQLException {
        // Issue 13369: Doris FE rejected the source query plan SQL when a read field such as
        // "from" was a Doris keyword. The Assert sink checks the single seeded row below.
        initializeJdbcTable();
        try {
            try (Statement statement = conn.createStatement()) {
                statement.execute(
                        String.format(
                                "create table if not exists `%s`.`%s`(\n"
                                        + "`id` int not null,\n"
                                        + "`from` varchar(32) null,\n"
                                        + "`desc` varchar(32) null,\n"
                                        + "`to` int null,\n"
                                        + "`system` varchar(32) null\n"
                                        + ")\n"
                                        + "DUPLICATE KEY(`id`)\n"
                                        + "DISTRIBUTED BY HASH(`id`) BUCKETS 1\n"
                                        + "properties(\n"
                                        + "\"replication_allocation\" = \"tag.location.default: 1\""
                                        + ");",
                                sourceDB, KEYWORD_COLUMN_TABLE));
                // A run killed before the finally block can leave a row behind. Truncate it so
                // the Assert sink still sees exactly one row.
                statement.execute(
                        String.format("truncate table `%s`.`%s`", sourceDB, KEYWORD_COLUMN_TABLE));
                statement.execute(
                        String.format(
                                "insert into `%s`.`%s` values (1, 'beijing', 'first', 7, 'erp')",
                                sourceDB, KEYWORD_COLUMN_TABLE));
            }
            Container.ExecResult execResult =
                    container.executeJob("/doris_source_keyword_columns_to_assert.conf");
            Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
        } finally {
            dropTable(sourceDB, KEYWORD_COLUMN_TABLE);
        }
    }

    @TestTemplate
    public void testTimestampTzZoneWarning(TestContainer container)
            throws IOException, InterruptedException {
        initializeJdbcTable();
        try {
            Container.ExecResult unsetResult =
                    container.executeJob("/fake_timestamp_tz_to_doris_zone_unset.conf");
            Assertions.assertEquals(0, unsetResult.getExitCode(), unsetResult.getStderr());
            Container.ExecResult explicitResult =
                    container.executeJob("/fake_timestamp_tz_to_doris_zone_explicit.conf");
            Assertions.assertEquals(0, explicitResult.getExitCode(), explicitResult.getStderr());

            // Where the writer's log ends up depends on the engine, so search both.
            String logs =
                    unsetResult.getStdout()
                            + unsetResult.getStderr()
                            + explicitResult.getStdout()
                            + explicitResult.getStderr()
                            + container.getServerLogs();
            Matcher warning = TIMESTAMP_TZ_WARNING.matcher(logs);
            Assertions.assertTrue(
                    warning.find(), "No TIMESTAMP_TZ zone warning for " + TZ_UNSET_TABLE);
            Assertions.assertFalse(
                    logs.contains("Doris sink table " + sinkDB + "." + TZ_EXPLICIT_TABLE),
                    "Unexpected TIMESTAMP_TZ zone warning for " + TZ_EXPLICIT_TABLE);

            // The warning names the zone the value was written in; the explicit zone is a control.
            ZoneId jvmZone = ZoneId.of(warning.group(1));
            LocalDateTime expectedUnset =
                    TZ_SOURCE_VALUE.atZoneSameInstant(jvmZone).toLocalDateTime();
            LocalDateTime expectedExplicit =
                    TZ_SOURCE_VALUE.atZoneSameInstant(ZoneId.of("Asia/Shanghai")).toLocalDateTime();
            await().atMost(60, TimeUnit.SECONDS)
                    .pollInterval(2, TimeUnit.SECONDS)
                    .ignoreExceptions()
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        expectedUnset, readTimestampTz(TZ_UNSET_TABLE));
                                Assertions.assertEquals(
                                        expectedExplicit, readTimestampTz(TZ_EXPLICIT_TABLE));
                            });
        } finally {
            dropTable(sinkDB, TZ_UNSET_TABLE);
            dropTable(sinkDB, TZ_EXPLICIT_TABLE);
        }
    }

    @Test
    public void testRecoveryStopsOnRejectedProbeAndAbortsPendingLoad() throws Exception {
        String table = "doris_recovery";
        try (Statement statement = jdbcConnection.createStatement()) {
            statement.execute(createDatabase(sinkDB));
            statement.execute(
                    "CREATE TABLE "
                            + sinkDB
                            + "."
                            + table
                            + " (id BIGINT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1"
                            + " PROPERTIES (\"replication_num\" = \"1\")");
            try {
                DorisSinkWriter first = recoveryWriter(table, Collections.emptyList());
                List<DorisSinkState> state;
                long pending;
                try {
                    state = first.snapshotState(3L);
                    first.write(new SeaTunnelRow(new Object[] {7L}));
                    pending = first.prepareCommit().get().getTxbID();
                } finally {
                    first.close();
                }
                assertTransactionStatus(statement, pending, "PRECOMMITTED");

                // A rejected restored prefix must stop initialization before active-prefix cleanup.
                List<DorisSinkState> invalid =
                        Collections.singletonList(new DorisSinkState("bad prefix", 3L));
                DorisConnectorException rejection =
                        Assertions.assertThrows(
                                DorisConnectorException.class,
                                () -> recoveryWriter(table, invalid));
                Assertions.assertTrue(rejection.getCause().getMessage().contains("bad prefix_4"));
                assertTransactionStatus(statement, pending, "PRECOMMITTED");

                // Recovery must abort checkpoint 4 and finish the empty probe for checkpoint 5.
                DorisSinkWriter restored = recoveryWriter(table, state);
                try {
                    assertTransactionStatus(statement, pending, "ABORTED");
                    restored.snapshotState(4L);
                    restored.write(new SeaTunnelRow(new Object[] {8L}));
                    long reused = restored.prepareCommit().get().getTxbID();
                    assertTransactionStatus(statement, reused, "PRECOMMITTED");
                    restored.abortPrepare();
                    assertTransactionStatus(statement, reused, "ABORTED");
                } finally {
                    restored.close();
                }
            } finally {
                statement.execute("DROP TABLE IF EXISTS " + sinkDB + "." + table);
            }
        }
    }

    private DorisSinkWriter recoveryWriter(String table, List<DorisSinkState> state) {
        // From the test JVM, use the mapped BE port for both Stream Load endpoints.
        // An FE redirect would point at the container's private network address.
        Map<String, Object> options = new HashMap<>();
        options.put("fenodes", container.getHost() + ":" + container.getMappedPort(BE_HTTP_PORT));
        options.put("username", USERNAME);
        options.put("password", PASSWORD);
        options.put("database", sinkDB);
        options.put("table", table);
        options.put("sink.enable-2pc", true);
        options.put("sink.label-prefix", "recovery");
        Map<String, String> properties = new HashMap<>();
        properties.put("format", "json");
        properties.put("read_json_by_line", "true");
        options.put("doris.config", properties);
        DorisSinkConfig config = DorisSinkConfig.of(ReadonlyConfig.fromMap(options));
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.LONG_TYPE, (Long) null, true, null, null))
                        .build();
        CatalogTable target =
                CatalogTable.of(
                        TableIdentifier.of("doris", sinkDB, table),
                        schema,
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "");
        return new DorisSinkWriter(
                new DefaultSinkWriterContext(0, 1), state, target, config, "job");
    }

    private void assertTransactionStatus(Statement statement, long txnId, String expected)
            throws SQLException {
        try (ResultSet result =
                statement.executeQuery(
                        "SHOW TRANSACTION FROM " + sinkDB + " WHERE ID = " + txnId)) {
            Assertions.assertTrue(result.next());
            Assertions.assertEquals(expected, result.getString("TransactionStatus"));
        }
    }

    protected void checkSinkData() {
        try {
            String sourceRelation = String.format("%s.%s where F_ID > 50", sourceDB, UNIQUE_TABLE);
            String sinkRelation = String.format("%s.%s", sinkDB, UNIQUE_TABLE);
            awaitSinkRowCountMatchesSource(sourceRelation, sinkRelation);

            PreparedStatement sourcePre =
                    conn.prepareStatement(DorisCatalogUtil.TABLE_SCHEMA_QUERY);
            sourcePre.setString(1, sourceDB);
            sourcePre.setString(2, UNIQUE_TABLE);
            ResultSet sourceResultSet = sourcePre.executeQuery();

            PreparedStatement sinkPre = conn.prepareStatement(DorisCatalogUtil.TABLE_SCHEMA_QUERY);
            sinkPre.setString(1, sinkDB);
            sinkPre.setString(2, UNIQUE_TABLE);
            ResultSet sinkResultSet = sinkPre.executeQuery();

            while (sourceResultSet.next()) {
                if (sinkResultSet.next()) {
                    String sourceColumnType = sourceResultSet.getString("COLUMN_TYPE");
                    String sinkColumnType = sinkResultSet.getString("COLUMN_TYPE");
                    // because seatunnel type can not save the scale and length of the key type and
                    // value type in the MapType,
                    // so we use the longest scale on the doris sink to prevent data overflow.
                    if (sourceColumnType.equalsIgnoreCase("map<varchar(200),tinyint(1)>")) {
                        Assertions.assertEquals("map<string,tinyint(1)>", sinkColumnType);
                        continue;
                    }

                    if (sourceColumnType.equalsIgnoreCase("map<char(1),tinyint(4)>")) {
                        Assertions.assertEquals("map<string,tinyint(4)>", sinkColumnType);
                        continue;
                    }

                    if (sourceColumnType.equalsIgnoreCase("map<smallint(6),largeint>")) {
                        Assertions.assertEquals(
                                "map<smallint(6),decimalv3(20, 0)>", sinkColumnType);
                        continue;
                    }

                    if (sourceColumnType.equalsIgnoreCase("map<largeint,double>")) {
                        Assertions.assertEquals("map<decimalv3(20, 0),double>", sinkColumnType);
                        continue;
                    }

                    if (sourceColumnType.equalsIgnoreCase("map<date,datetime>")) {
                        Assertions.assertEquals("map<date,datetime(6)>", sinkColumnType);
                        continue;
                    }

                    if (sourceColumnType.equalsIgnoreCase("map<datetime,char(20)>")) {
                        Assertions.assertEquals("map<datetime(6),string>", sinkColumnType);
                        continue;
                    }

                    if (sourceColumnType.equalsIgnoreCase("map<char(20),varchar(255)>")) {
                        Assertions.assertEquals("map<string,string>", sinkColumnType);
                        continue;
                    }

                    if (sourceColumnType.equalsIgnoreCase("map<varchar(255),string>")) {
                        Assertions.assertEquals("map<string,string>", sinkColumnType);
                        continue;
                    }

                    Assertions.assertEquals(
                            sourceColumnType.toUpperCase(Locale.ROOT),
                            sinkColumnType.toUpperCase(Locale.ROOT));
                }
            }

            checkSourceAndSinkTableDate(sourceRelation, sinkRelation, UNIQUE_TABLE_COLUMN_STRING);
            clearUniqueTable();
        } catch (Exception e) {
            throw new RuntimeException("Doris connection error", e);
        }
    }

    protected void initializeJdbcTable() {
        try {
            URLClassLoader urlClassLoader =
                    new URLClassLoader(
                            new URL[] {mysqlDriverJarPath().toUri().toURL()},
                            DorisIT.class.getClassLoader());
            Thread.currentThread().setContextClassLoader(urlClassLoader);
            Driver driver = (Driver) urlClassLoader.loadClass(DRIVER_CLASS).newInstance();
            Properties props = new Properties();
            props.put("user", USERNAME);
            props.put("password", PASSWORD);
            conn =
                    driver.connect(
                            String.format(
                                    URL, container.getHost(), container.getMappedPort(QUERY_PORT)),
                            props);
            try (Statement statement = conn.createStatement()) {
                // create test databases
                statement.execute(createDatabase(sourceDB));
                statement.execute(createDatabase(sinkDB));
                log.info("create source and sink database succeed");
                // create source and sink table
                statement.execute(createUniqueTableForTest(sourceDB));
                statement.execute(createDuplicateTableForTest(sourceDB));
                log.info("create source and sink table succeed");
            } catch (SQLException e) {
                throw new RuntimeException("Initializing table failed!", e);
            }
        } catch (Exception e) {
            throw new RuntimeException("Initializing jdbc failed!", e);
        }
    }

    protected void batchInsertUniqueTableData() {
        List<SeaTunnelRow> rows = genUniqueTableTestData(100L);
        try {
            conn.setAutoCommit(false);
            try (PreparedStatement preparedStatement =
                    conn.prepareStatement(INIT_UNIQUE_TABLE_DATA_SQL)) {
                for (int i = 0; i < rows.size(); i++) {
                    if (i % 10 == 0) {
                        for (int index = 0; index < rows.get(i).getFields().length; index++) {
                            preparedStatement.setObject(index + 1, null);
                        }
                    } else {
                        for (int index = 0; index < rows.get(i).getFields().length; index++) {
                            preparedStatement.setObject(index + 1, rows.get(i).getFields()[index]);
                        }
                    }
                    preparedStatement.addBatch();
                }
                preparedStatement.executeBatch();
            }
            conn.commit();
        } catch (Exception exception) {
            log.error(ExceptionUtils.getMessage(exception));
            String message = ExceptionUtils.getMessage(exception);
            getErrorUrl(message);
            throw new RuntimeException("get connection error", exception);
        }
        log.info("insert data succeed");
    }

    @AfterAll
    public void close() throws SQLException {
        if (conn != null) {
            conn.close();
        }
    }

    public void getErrorUrl(String message) {
        // Using regular expressions to match URLs
        Pattern pattern = Pattern.compile("http://[\\w./?=&-_]+");
        Matcher matcher = pattern.matcher(message);
        String urlString = null;
        if (matcher.find()) {
            log.error("Found URL: " + matcher.group());
            urlString = matcher.group();
        } else {
            log.error("No URL found.");
            return;
        }

        try {
            URL url = new URL(urlString);
            HttpURLConnection connection = (HttpURLConnection) url.openConnection();

            // Set the request method
            connection.setRequestMethod("GET");

            // Set the connection timeout
            connection.setConnectTimeout(5000);
            // Set the read timeout
            connection.setReadTimeout(5000);

            int responseCode = connection.getResponseCode();

            if (responseCode == HttpURLConnection.HTTP_OK) {
                BufferedReader in =
                        new BufferedReader(new InputStreamReader(connection.getInputStream()));
                String inputLine;
                StringBuilder response = new StringBuilder();

                while ((inputLine = in.readLine()) != null) {
                    response.append(inputLine);
                }
                in.close();
            } else {
                log.error("GET request not worked");
            }
        } catch (Exception e) {
            log.error(ExceptionUtils.getMessage(e));
        }
    }

    private void hostIptables(String dorisPid, String action)
            throws IOException, InterruptedException {
        Process process =
                new ProcessBuilder(
                                "sudo",
                                "nsenter",
                                "-t",
                                dorisPid,
                                "-n",
                                "iptables",
                                action,
                                "INPUT",
                                "-p",
                                "tcp",
                                "--dport",
                                "9999",
                                "-j",
                                "DROP")
                        .redirectErrorStream(true)
                        .start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int exitCode = process.waitFor();
        Assertions.assertEquals(
                0, exitCode, "failed to update the container INPUT chain: " + output);
    }

    private LocalDateTime readTimestampTz(String table) throws SQLException {
        try (Statement statement = conn.createStatement();
                ResultSet resultSet =
                        statement.executeQuery(
                                String.format(
                                        "select cast(F_TS as string) from %s.%s where F_ID = 1",
                                        sinkDB, table))) {
            Assertions.assertTrue(resultSet.next(), "No row in " + table);
            String value = resultSet.getString(1);
            Assertions.assertFalse(resultSet.next(), "More than one row in " + table);
            return LocalDateTime.parse(value.substring(0, 19).replace(' ', 'T'));
        }
    }

    private void dropTable(String db, String table) {
        try (Statement statement = conn.createStatement()) {
            statement.execute(String.format("DROP TABLE IF EXISTS %s.%s", db, table));
        } catch (SQLException e) {
            throw new RuntimeException("Failed to drop " + db + "." + table, e);
        }
    }

    private void checkAllTypeSinkData() {
        try {
            String sourceRelation = String.format("%s.%s", sourceDB, DUPLICATE_TABLE);
            String sinkRelation = String.format("%s.%s", sinkDB, DUPLICATE_TABLE);
            awaitSinkRowCountMatchesSource(sourceRelation, sinkRelation);

            try (PreparedStatement ps =
                    conn.prepareStatement(DorisCatalogUtil.TABLE_SCHEMA_QUERY)) {
                ps.setString(1, sinkDB);
                ps.setString(2, DUPLICATE_TABLE);
                try (ResultSet resultSet = ps.executeQuery()) {
                    while (resultSet.next()) {
                        String columnName = resultSet.getString("COLUMN_NAME");
                        String columnType = resultSet.getString("COLUMN_TYPE");
                        Assertions.assertEquals(
                                checkColumnTypeMap.get(columnName).toUpperCase(Locale.ROOT),
                                columnType.toUpperCase(Locale.ROOT));
                    }
                }
            }

            checkSourceAndSinkTableDate(
                    sourceRelation, sinkRelation, DUPLICATE_TABLE_COLUMN_STRING);
            clearDuplicateTable();
        } catch (Exception e) {
            throw new RuntimeException("Doris connection error", e);
        }
    }

    private void checkSourceAndSinkTableDate(
            String sourceRelation, String sinkRelation, String columnsString) throws Exception {
        String sourceSql = String.format("select * from %s order by F_ID", sourceRelation);
        String sinkSql = String.format("select * from %s order by F_ID", sinkRelation);
        List<String> columnList =
                Arrays.stream(columnsString.split(","))
                        .map(x -> x.trim())
                        .collect(Collectors.toList());
        Statement sourceStatement =
                conn.createStatement(ResultSet.TYPE_SCROLL_SENSITIVE, ResultSet.CONCUR_READ_ONLY);
        Statement sinkStatement =
                conn.createStatement(ResultSet.TYPE_SCROLL_SENSITIVE, ResultSet.CONCUR_READ_ONLY);
        ResultSet sourceResultSet = sourceStatement.executeQuery(sourceSql);
        ResultSet sinkResultSet = sinkStatement.executeQuery(sinkSql);
        Assertions.assertEquals(
                sourceResultSet.getMetaData().getColumnCount(),
                sinkResultSet.getMetaData().getColumnCount());
        while (sourceResultSet.next()) {
            if (sinkResultSet.next()) {
                for (String column : columnList) {
                    Object source = sourceResultSet.getObject(column);
                    Object sink = sinkResultSet.getObject(column);
                    if (!Objects.deepEquals(source, sink)) {
                        // source read map<xx,datetime> will create map<xx,datetime(6)> in doris
                        // sink, because seatunnel type can not save the scale in MapType
                        // so we use the longest scale on the doris sink to prevent data overflow.
                        String sinkStr = sink.toString().replaceAll(".000000", "");
                        Assertions.assertEquals(source, sinkStr);
                    }
                }
            }
        }
        // Check the row numbers is equal
        sourceResultSet.last();
        sinkResultSet.last();
        Assertions.assertEquals(sourceResultSet.getRow(), sinkResultSet.getRow());
    }

    private Integer tableCount(String db, String table) {
        try {
            return countRows(String.format("%s.%s", db, table));
        } catch (Exception e) {
            throw new RuntimeException("Failed to check data in Doris server", e);
        }
    }

    private int countRows(String relation) throws SQLException {
        String sql = String.format("select count(*) from %s", relation);
        try (Statement statement = conn.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            return resultSet.next() ? resultSet.getInt(1) : -1;
        }
    }

    /**
     * Waits for the sink to publish all expected rows before comparing their values. Using the same
     * source relation for the count and the comparison preserves any filter in the job.
     */
    private void awaitSinkRowCountMatchesSource(String sourceRelation, String sinkRelation)
            throws SQLException {
        int sourceRows = countRows(sourceRelation);
        Assertions.assertTrue(sourceRows > 0, "Expected rows in Doris source: " + sourceRelation);
        await().atMost(60, TimeUnit.SECONDS)
                .pollInterval(2, TimeUnit.SECONDS)
                // Retry JDBC query failures while Doris is publishing.
                .ignoreExceptionsInstanceOf(SQLException.class)
                .untilAsserted(() -> Assertions.assertEquals(sourceRows, countRows(sinkRelation)));
    }

    private void clearUniqueTable() {
        try (Statement statement = conn.createStatement()) {
            statement.execute(String.format("TRUNCATE TABLE %s.%s", sourceDB, UNIQUE_TABLE));
            statement.execute(String.format("TRUNCATE TABLE %s.%s", sinkDB, UNIQUE_TABLE));
        } catch (SQLException e) {
            throw new RuntimeException("test doris server image error", e);
        }
    }

    private void clearDuplicateTable() {
        try (Statement statement = conn.createStatement()) {
            statement.execute(String.format("TRUNCATE TABLE %s.%s", sourceDB, DUPLICATE_TABLE));
            statement.execute(String.format("TRUNCATE TABLE %s.%s", sinkDB, DUPLICATE_TABLE));
        } catch (SQLException e) {
            throw new RuntimeException("test doris server image error", e);
        }
    }

    private String createDatabase(String db) {
        return String.format("CREATE DATABASE IF NOT EXISTS %s ;", db);
    }

    private String createUniqueTableForTest(String db) {
        String createTableSql =
                "create table if not exists `%s`.`%s`(\n"
                        + "F_ID bigint null,\n"
                        + "F_INT int null,\n"
                        + "F_BIGINT bigint null,\n"
                        + "F_TINYINT tinyint null,\n"
                        + "F_SMALLINT smallint null,\n"
                        + "F_DECIMAL decimal(18,6) null,\n"
                        + "F_LARGEINT largeint null,\n"
                        + "F_BOOLEAN boolean null,\n"
                        + "F_DOUBLE double null,\n"
                        + "F_FLOAT float null,\n"
                        + "F_CHAR char null,\n"
                        + "F_VARCHAR_11 varchar(11) null,\n"
                        + "F_STRING string null,\n"
                        + "F_DATETIME_P datetime(6),\n"
                        + "F_DATETIME datetime,\n"
                        + "F_DATE date,\n"
                        + "MAP_VARCHAR_BOOLEAN map<varchar(200),boolean>,\n"
                        + "MAP_CHAR_TINYINT MAP<CHAR, TINYINT>,\n"
                        + "MAP_STRING_SMALLINT MAP<STRING, SMALLINT>,\n"
                        + "MAP_INT_INT MAP<INT, INT>,\n"
                        + "MAP_TINYINT_BIGINT MAP<TINYINT, BIGINT>,\n"
                        + "MAP_SMALLINT_LARGEINT MAP<SMALLINT, LARGEINT>,\n"
                        + "MAP_BIGINT_FLOAT MAP<BIGINT, FLOAT>,\n"
                        + "MAP_LARGEINT_DOUBLE MAP<LARGEINT, DOUBLE>,\n"
                        + "MAP_STRING_DECIMAL MAP<STRING, DECIMAL(10,2)>,\n"
                        + "MAP_DECIMAL_DATE MAP<DECIMAL(10,2), DATE>,\n"
                        + "MAP_DATE_DATETIME MAP<DATE, DATETIME>,\n"
                        + "MAP_DATETIME_CHAR MAP<DATETIME, CHAR(20)>,\n"
                        + "MAP_CHAR_VARCHAR MAP<CHAR(20), VARCHAR(255)>,\n"
                        + "MAP_VARCHAR_STRING MAP<VARCHAR(255), STRING>\n"
                        + ")\n"
                        + "UNIQUE KEY(`F_ID`)\n"
                        + "DISTRIBUTED BY HASH(`F_ID`) BUCKETS 1\n"
                        + "properties(\n"
                        + "\"replication_allocation\" = \"tag.location.default: 1\""
                        + ");";
        return String.format(createTableSql, db, UNIQUE_TABLE);
    }

    private String createDuplicateTableForTest(String db) {
        String createDuplicateTableSql =
                "create table if not exists `%s`.`%s`(\n"
                        + "F_ID bigint null,\n"
                        + "F_INT int null,\n"
                        + "F_BIGINT bigint null,\n"
                        + "F_TINYINT tinyint null,\n"
                        + "F_SMALLINT smallint null,\n"
                        + "F_DECIMAL decimal(18,6) null,\n"
                        + "F_DECIMAL_V3 decimalv3(28,10) null,\n"
                        + "F_LARGEINT largeint null,\n"
                        + "F_BOOLEAN boolean null,\n"
                        + "F_DOUBLE double null,\n"
                        + "F_FLOAT float null,\n"
                        + "F_CHAR char null,\n"
                        + "F_VARCHAR_11 varchar(11) null,\n"
                        + "F_STRING string null,\n"
                        + "F_DATETIME_P datetime(6),\n"
                        + "F_DATETIME_V2 datetimev2(6),\n"
                        + "F_DATETIME datetime,\n"
                        + "F_DATE date,\n"
                        + "F_DATE_V2 datev2,\n"
                        + "F_JSON json,\n"
                        + "F_JSONB jsonb,\n"
                        + "F_ARRAY_BOOLEAN ARRAY<boolean>,\n"
                        + "F_ARRAY_BYTE ARRAY<tinyint>,\n"
                        + "F_ARRAY_SHOT ARRAY<smallint>,\n"
                        + "F_ARRAY_INT ARRAY<int>,\n"
                        + "F_ARRAY_BIGINT ARRAY<bigint>,\n"
                        + "F_ARRAY_FLOAT ARRAY<float>,\n"
                        + "F_ARRAY_DOUBLE ARRAY<double>,\n"
                        + "F_ARRAY_STRING_CHAR ARRAY<char(10)>,\n"
                        + "F_ARRAY_STRING_VARCHAR ARRAY<varchar(100)>,\n"
                        + "F_ARRAY_STRING_LARGEINT ARRAY<largeint>,\n"
                        + "F_ARRAY_STRING_STRING ARRAY<string>,\n"
                        + "F_ARRAY_DECIMAL ARRAY<decimalv3(10,2)>,\n"
                        + "F_ARRAY_DATE ARRAY<date>,\n"
                        + "F_ARRAY_DATETIME ARRAY<datetime>\n"
                        + ")\n"
                        + "Duplicate KEY(`F_ID`)\n"
                        + "DISTRIBUTED BY HASH(`F_ID`) BUCKETS 1\n"
                        + "properties(\n"
                        + "\"replication_allocation\" = \"tag.location.default: 1\""
                        + ");";
        checkColumnTypeMap = new HashMap<>();
        checkColumnTypeMap.put("F_ID", "bigint(20)");
        checkColumnTypeMap.put("F_INT", "int(11)");
        checkColumnTypeMap.put("F_BIGINT", "bigint(20)");
        checkColumnTypeMap.put("F_TINYINT", "tinyint(4)");
        checkColumnTypeMap.put("F_SMALLINT", "smallint(6)");
        checkColumnTypeMap.put("F_DECIMAL", "decimalv3(18, 6)");
        checkColumnTypeMap.put("F_DECIMAL_V3", "decimalv3(28, 10)");
        checkColumnTypeMap.put("F_LARGEINT", "largeint");
        checkColumnTypeMap.put("F_BOOLEAN", "tinyint(1)");
        checkColumnTypeMap.put("F_DOUBLE", "double");
        checkColumnTypeMap.put("F_FLOAT", "float");
        checkColumnTypeMap.put("F_CHAR", "char(1)");
        checkColumnTypeMap.put("F_VARCHAR_11", "varchar(11)");
        checkColumnTypeMap.put("F_STRING", "string");
        checkColumnTypeMap.put("F_DATETIME_P", "datetime(6)");
        checkColumnTypeMap.put("F_DATETIME_V2", "datetime(6)");
        checkColumnTypeMap.put("F_DATETIME", "datetime");
        checkColumnTypeMap.put("F_DATE", "date");
        checkColumnTypeMap.put("F_DATE_V2", "date");
        checkColumnTypeMap.put("F_JSON", "json");
        checkColumnTypeMap.put("F_JSONB", "json");
        checkColumnTypeMap.put("F_ARRAY_BOOLEAN", "ARRAY<tinyint(1)>");
        checkColumnTypeMap.put("F_ARRAY_BYTE", "ARRAY<tinyint(4)>");
        checkColumnTypeMap.put("F_ARRAY_SHOT", "ARRAY<smallint(6)>");
        checkColumnTypeMap.put("F_ARRAY_INT", "ARRAY<int(11)>");
        checkColumnTypeMap.put("F_ARRAY_BIGINT", "ARRAY<bigint(20)>");
        checkColumnTypeMap.put("F_ARRAY_FLOAT", "ARRAY<float>");
        checkColumnTypeMap.put("F_ARRAY_DOUBLE", "ARRAY<double>");
        checkColumnTypeMap.put("F_ARRAY_STRING_CHAR", "ARRAY<string>");
        checkColumnTypeMap.put("F_ARRAY_STRING_VARCHAR", "ARRAY<string>");
        checkColumnTypeMap.put("F_ARRAY_STRING_LARGEINT", "ARRAY<decimalv3(20, 0)>");
        checkColumnTypeMap.put("F_ARRAY_STRING_STRING", "ARRAY<string>");
        checkColumnTypeMap.put("F_ARRAY_DECIMAL", "ARRAY<decimalv3(10, 2)>");
        checkColumnTypeMap.put("F_ARRAY_DATE", "ARRAY<date>");
        checkColumnTypeMap.put("F_ARRAY_DATETIME", "ARRAY<datetime>");

        return String.format(createDuplicateTableSql, db, DUPLICATE_TABLE);
    }

    private void batchInsertDuplicateTableData() {
        List<SeaTunnelRow> rows = genDuplicateTableTestData(100L);
        try {
            conn.setAutoCommit(false);
            try (PreparedStatement preparedStatement =
                    conn.prepareStatement(INIT_DUPLICATE_TABLE_DATA_SQL)) {
                for (int i = 0; i < rows.size(); i++) {
                    for (int index = 0; index < rows.get(i).getFields().length; index++) {
                        preparedStatement.setObject(index + 1, rows.get(i).getFields()[index]);
                    }
                    preparedStatement.addBatch();
                }
                preparedStatement.executeBatch();
            }
            conn.commit();
        } catch (Exception exception) {
            log.error(ExceptionUtils.getMessage(exception));
            throw new RuntimeException("get connection error", exception);
        }
        log.info("insert all type data succeed");
    }

    private List<SeaTunnelRow> genUniqueTableTestData(Long nums) {
        List<SeaTunnelRow> datas = new ArrayList<>();
        Map<String, Boolean> varcharBooleanMap = new HashMap<>();
        varcharBooleanMap.put("aa", true);

        Map<String, Byte> charTinyintMap = new HashMap<>();
        charTinyintMap.put("a", (byte) 1);

        Map<String, Short> stringSmallintMap = new HashMap<>();
        stringSmallintMap.put("aa", Short.valueOf("1"));

        Map<Integer, Integer> intIntMap = new HashMap<>();
        intIntMap.put(1, 1);

        Map<Byte, Long> tinyintBigintMap = new HashMap<>();
        tinyintBigintMap.put((byte) 1, 1L);

        Map<Short, Long> smallintLargeintMap = new HashMap<>();
        smallintLargeintMap.put(Short.valueOf("1"), Long.valueOf("11"));

        Map<Long, Float> bigintFloatMap = new HashMap<>();
        bigintFloatMap.put(Long.valueOf("1"), Float.valueOf("11.1"));

        Map<Long, Double> largeintDoubtMap = new HashMap<>();
        largeintDoubtMap.put(11L, Double.valueOf("11.1"));

        String stringDecimalMap = "{\"11\":\"10.2\"}";

        String decimalDateMap = "{\"10.02\":\"2020-02-01\"}";

        String dateDatetimeMap = "{\"2020-02-01\":\"2020-02-01 12:00:00\"}";

        String datetimeCharMap = "{\"2020-02-01 12:00:00\":\"1\"}";

        String charVarcharMap = "{\"1\":\"11\"}";

        String varcharStringMap = "{\"11\":\"11\"}";
        for (int i = 0; i < nums; i++) {
            datas.add(
                    new SeaTunnelRow(
                            new Object[] {
                                Long.valueOf(i),
                                GenerateTestData.genInt(),
                                GenerateTestData.genBigint(),
                                GenerateTestData.genTinyint(),
                                GenerateTestData.genSmallint(),
                                GenerateTestData.genBigDecimal(18, 6),
                                GenerateTestData.genBigInteger(126),
                                GenerateTestData.genBoolean(),
                                GenerateTestData.genDouble(),
                                GenerateTestData.genFloat(0, 1000),
                                GenerateTestData.genString(1),
                                GenerateTestData.genString(11),
                                GenerateTestData.genString(12),
                                GenerateTestData.genDatetimeString(false),
                                GenerateTestData.genDatetimeString(true),
                                GenerateTestData.genDateString(),
                                JsonUtils.toJsonString(varcharBooleanMap),
                                JsonUtils.toJsonString(charTinyintMap),
                                JsonUtils.toJsonString(stringSmallintMap),
                                JsonUtils.toJsonString(intIntMap),
                                JsonUtils.toJsonString(tinyintBigintMap),
                                JsonUtils.toJsonString(smallintLargeintMap),
                                JsonUtils.toJsonString(bigintFloatMap),
                                JsonUtils.toJsonString(largeintDoubtMap),
                                stringDecimalMap,
                                decimalDateMap,
                                dateDatetimeMap,
                                datetimeCharMap,
                                charVarcharMap,
                                varcharStringMap
                            }));
        }
        log.info("generate test data succeed");
        return datas;
    }

    private List<SeaTunnelRow> genDuplicateTableTestData(Long nums) {
        List<SeaTunnelRow> datas = new ArrayList<>();
        for (int i = 0; i < nums; i++) {
            datas.add(
                    new SeaTunnelRow(
                            new Object[] {
                                Long.valueOf(i),
                                GenerateTestData.genInt(),
                                GenerateTestData.genBigint(),
                                GenerateTestData.genTinyint(),
                                GenerateTestData.genSmallint(),
                                GenerateTestData.genBigDecimal(18, 6),
                                GenerateTestData.genBigDecimal(28, 10),
                                GenerateTestData.genBigInteger(126),
                                GenerateTestData.genBoolean(),
                                GenerateTestData.genDouble(),
                                GenerateTestData.genFloat(0, 1000),
                                GenerateTestData.genString(1),
                                GenerateTestData.genString(11),
                                GenerateTestData.genString(12),
                                GenerateTestData.genDatetimeString(false),
                                GenerateTestData.genDatetimeString(false),
                                GenerateTestData.genDatetimeString(true),
                                GenerateTestData.genDateString(),
                                GenerateTestData.genDateString(),
                                GenerateTestData.genJsonString(),
                                GenerateTestData.genJsonString(),
                                Arrays.toString(new boolean[] {true, true, false}),
                                Arrays.toString(new byte[] {1, 2, 3}),
                                Arrays.toString(new short[] {1, 2, 3}),
                                Arrays.toString(new int[] {1, 2, 3}),
                                Arrays.toString(new long[] {1L, 2L, 3L}),
                                Arrays.toString(new float[] {1.0F, 1.0F, 1.0F}),
                                Arrays.toString(new double[] {1.0, 1.0, 1.0}),
                                Arrays.toString(new String[] {"1", "1"}),
                                Arrays.toString(new String[] {"1", "1"}),
                                Arrays.toString(new String[] {"1", "1"}),
                                Arrays.toString(new String[] {"1", "1"}),
                                Arrays.toString(
                                        new BigDecimal[] {
                                            new BigDecimal("10.02"), new BigDecimal("10.03")
                                        }),
                                Arrays.toString(new String[] {"2020-06-09", "2020-06-10"}),
                                Arrays.toString(
                                        new String[] {"2020-06-09 12:02:02", "2020-06-10 12:02:02"})
                            }));
        }
        log.info("generate test data succeed");
        return datas;
    }
}
