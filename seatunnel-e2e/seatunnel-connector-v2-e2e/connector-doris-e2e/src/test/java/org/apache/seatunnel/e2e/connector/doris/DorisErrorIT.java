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

import org.apache.seatunnel.connectors.doris.exception.DorisConnectorErrorCode;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.given;

@Slf4j
public class DorisErrorIT extends AbstractDorisIT {
    private static final String TABLE = "doris_e2e_table";

    private static final String sinkDB = "e2e_sink";

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.of(com.mysql.cj.jdbc.Driver.class)
                            .copyTo(container, "/tmp/seatunnel/plugins/jdbc/lib");

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "flink/spark failed reason not same")
    public void testDoris(TestContainer container) throws InterruptedException, ExecutionException {
        initializeJdbcTable();
        CompletableFuture<Container.ExecResult> future =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/fake_source_and_doris_sink_timeout_error.conf");
                            } catch (IOException | InterruptedException e) {
                                throw new RuntimeException(e);
                            }
                        });
        // Keep the Doris sink job running before stopping Doris so this test exercises the
        // stream-load failure path instead of an early submission failure.
        given().pollInterval(1, TimeUnit.SECONDS)
                .await()
                .during(10, TimeUnit.SECONDS)
                .atMost(15, TimeUnit.SECONDS)
                .until(() -> !future.isDone());
        super.container.stop();
        Container.ExecResult result = future.get();
        Assertions.assertNotEquals(0, result.getExitCode());
        Assertions.assertTrue(
                result.getStderr().contains(DorisConnectorErrorCode.STREAM_LOAD_FAILED.getCode()));
        Assertions.assertTrue(
                result.getStderr()
                        .contains(DorisConnectorErrorCode.STREAM_LOAD_FAILED.getDescription()));
        log.info("doris error log: \n" + result.getStderr());
        super.container.start();
        // wait for the container to restart
        given().pollInterval(20, TimeUnit.SECONDS)
                .await()
                .atMost(360, TimeUnit.SECONDS)
                .untilAsserted(this::initializeJdbcConnection);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "CONTINUE_OTHER_TABLES retry behavior is specific to Zeta")
    public void testMultiTableStreamLoadRejectionPreservedAcrossRetries(TestContainer container)
            throws IOException, InterruptedException, SQLException {
        String okTable = "doris_retry_ok_table";
        String failTable = "doris_retry_fail_table";
        try {
            try (Statement statement = jdbcConnection.createStatement()) {
                statement.execute(createDatabase(sinkDB));
                statement.execute(String.format("DROP TABLE IF EXISTS `%s`.`%s`", sinkDB, okTable));
                statement.execute(
                        String.format("DROP TABLE IF EXISTS `%s`.`%s`", sinkDB, failTable));
                statement.execute(
                        String.format(
                                "CREATE TABLE `%s`.`%s` (\n"
                                        + "`F_ID` INT NOT NULL,\n"
                                        + "`F_VAL` VARCHAR(64) NOT NULL\n"
                                        + ")\n"
                                        + "DUPLICATE KEY(`F_ID`)\n"
                                        + "DISTRIBUTED BY HASH(`F_ID`) BUCKETS 1\n"
                                        + "PROPERTIES (\n"
                                        + "\"replication_allocation\" = \"tag.location.default: 1\"\n"
                                        + ");",
                                sinkDB, okTable));
                statement.execute(
                        String.format(
                                "CREATE TABLE `%s`.`%s` (\n"
                                        + "`F_ID` INT NOT NULL,\n"
                                        + "`F_VAL` INT NOT NULL\n"
                                        + ")\n"
                                        + "DUPLICATE KEY(`F_ID`)\n"
                                        + "DISTRIBUTED BY HASH(`F_ID`) BUCKETS 1\n"
                                        + "PROPERTIES (\n"
                                        + "\"replication_allocation\" = \"tag.location.default: 1\"\n"
                                        + ");",
                                sinkDB, failTable));
            }

            Container.ExecResult execResult =
                    container.executeJob("/fake_multi_table_doris_sink_retry_error.conf");
            String errorOutput =
                    String.valueOf(execResult.getStderr())
                            + System.lineSeparator()
                            + String.valueOf(execResult.getStdout())
                            + System.lineSeparator()
                            + container.getServerLogs();
            Assertions.assertNotEquals(
                    0,
                    execResult.getExitCode(),
                    "Expected job to fail when a table Stream Load is rejected across retries:\n"
                            + errorOutput);
            Assertions.assertTrue(
                    errorOutput.contains("end with state FAILED"),
                    "Expected job to end with state FAILED:\n" + errorOutput);
            Assertions.assertTrue(
                    errorOutput.contains("[MULTI_TABLE_ISOLATED_FAILURE]"),
                    "Expected isolated failure summary in output:\n" + errorOutput);
            String fullFailTable = sinkDB + "." + failTable;
            String isolatedSummaryLine =
                    Arrays.stream(errorOutput.split("\\R"))
                            .filter(
                                    line ->
                                            line.contains("table=" + fullFailTable)
                                                    && line.contains("phase=checkpoint"))
                            .findFirst()
                            .orElse(null);
            Assertions.assertNotNull(
                    isolatedSummaryLine,
                    "Expected checkpoint failure summary line for "
                            + fullFailTable
                            + ":\n"
                            + errorOutput);
            Assertions.assertTrue(
                    isolatedSummaryLine.contains(
                            DorisConnectorErrorCode.STREAM_LOAD_FAILED.getCode()),
                    "Expected Doris STREAM_LOAD_FAILED code in summary line:\n"
                            + isolatedSummaryLine);
            Assertions.assertTrue(
                    isolatedSummaryLine.contains("DATA_QUALITY_ERROR")
                            || isolatedSummaryLine.contains("too many filtered rows"),
                    "Expected Doris rejection reason in summary line:\n" + isolatedSummaryLine);

            given().pollInterval(1, TimeUnit.SECONDS)
                    .await()
                    .atMost(45, TimeUnit.SECONDS)
                    .ignoreExceptions()
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        Arrays.asList("1:100", "2:200"),
                                        queryTableRows(sinkDB, okTable));
                                Assertions.assertTrue(queryTableRows(sinkDB, failTable).isEmpty());
                            });
        } finally {
            dropTableQuietly(sinkDB, okTable);
            dropTableQuietly(sinkDB, failTable);
        }
    }

    private List<String> queryTableRows(String db, String table) throws SQLException {
        List<String> rows = new ArrayList<>();
        String sql =
                String.format("SELECT F_ID, F_VAL FROM `%s`.`%s` ORDER BY F_ID, F_VAL", db, table);
        try (Statement statement = jdbcConnection.createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            while (rs.next()) {
                rows.add(rs.getInt(1) + ":" + rs.getString(2));
            }
        }
        return rows;
    }

    private void dropTableQuietly(String db, String table) {
        try (Statement statement = jdbcConnection.createStatement()) {
            statement.execute(String.format("DROP TABLE IF EXISTS `%s`.`%s`", db, table));
        } catch (Exception e) {
            log.warn("Failed to drop {}.{} after test", db, table, e);
        }
    }

    private void initializeJdbcTable() {
        try {
            try (Statement statement = jdbcConnection.createStatement()) {
                // create test databases
                statement.execute(createDatabase(sinkDB));
                log.info("create sink database succeed");
                // create sink table
                statement.execute(createTableForTest(sinkDB));
            } catch (SQLException e) {
                throw new RuntimeException("Initializing table failed!", e);
            }
        } catch (Exception e) {
            throw new RuntimeException("Initializing jdbc failed!", e);
        }
    }

    private String createDatabase(String db) {
        return String.format("CREATE DATABASE IF NOT EXISTS %s ;", db);
    }

    private String createTableForTest(String db) {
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
                        + "F_DATE date\n"
                        + ")\n"
                        + "duplicate KEY(`F_ID`)\n"
                        + "DISTRIBUTED BY HASH(`F_ID`) BUCKETS 1\n"
                        + "properties(\n"
                        + "\"replication_allocation\" = \"tag.location.default: 1\""
                        + ");";
        return String.format(createTableSql, db, TABLE);
    }
}
