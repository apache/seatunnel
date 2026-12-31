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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql;

import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlContainer;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlVersion;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason = "Currently SPARK and FLINK do not support restore")
public class MysqlTaggedGtidRestoreIT extends TestSuiteBase {

    private static final String MYSQL_USER_NAME = "mysqluser";
    private static final String MYSQL_USER_PASSWORD = "mysqlpw";
    private static final String MYSQL_DATABASE = "mysql_cdc";

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                            .copyTo(container, "/tmp/seatunnel/plugins/MySQL-CDC/lib");

    @TestTemplate
    public void testTaggedCheckpointWithRetainedAndPurgedStartupPrefix(TestContainer container)
            throws Exception {
        verifyStartupPrefix(container, false);
    }

    @TestTemplate
    public void testFilePositionCheckpointBeforeFirstTag(TestContainer container) throws Exception {
        verifyStartupPrefix(container, true);
    }

    private void verifyStartupPrefix(TestContainer container, boolean legacy) throws Exception {
        try (MySqlContainer mysql =
                new MySqlContainer(MySqlVersion.V8_4)
                        .withConfigurationOverride("docker/server-gtids/my8-4.cnf")
                        .withSetupSQL("docker/setup.sql")
                        .withCommand(
                                "--gtid-mode=ON",
                                "--enforce-gtid-consistency=ON",
                                "--server-id=9182",
                                "--log-bin=mysql-bin",
                                "--binlog-format=ROW")
                        .withNetwork(NETWORK)
                        .withNetworkAliases("mysql_tagged")
                        .withDatabaseName(MYSQL_DATABASE)
                        .withUsername(MYSQL_USER_NAME)
                        .withPassword(MYSQL_USER_PASSWORD)) {
            mysql.start();
            try (Connection connection =
                            DriverManager.getConnection(
                                    mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
                    Statement sql = connection.createStatement()) {
                sql.execute("CREATE TABLE tagged_source (id INT NOT NULL)");
                sql.execute("CREATE TABLE tagged_sink (id INT NOT NULL)");
                if (!legacy) {
                    insertTaggedBatch(sql, 1);
                    sql.execute("SET SESSION gtid_next='AUTOMATIC:idle'");
                }
                sql.execute("INSERT INTO tagged_source VALUES (-1)");
                sql.execute("FLUSH BINARY LOGS");
                sql.execute("INSERT INTO tagged_source VALUES (-2)");
                sql.execute("SET SESSION gtid_next='AUTOMATIC'");
                String file;
                List<String> variables;
                try (ResultSet status = sql.executeQuery("SHOW BINARY LOG STATUS")) {
                    Assertions.assertTrue(status.next());
                    file = status.getString(1);
                    variables =
                            Arrays.asList(
                                    "specific_offset_file=" + file,
                                    "specific_offset_pos=" + status.getLong(2));
                }
                if (legacy) {
                    // The checkpoint predates the server's first tagged transaction.
                    sql.execute("INSERT INTO tagged_source VALUES (4),(5),(6)");
                } else {
                    insertTaggedBatch(sql, 4);
                }
                String checkpoint = runTaggedJob(container, sql, variables, null, "4,5,6");

                // Restore twice from the same checkpoint. The append-only sink exposes replays.
                insertTaggedBatch(sql, 7);
                runTaggedJob(container, sql, variables, checkpoint, "4,5,6,7,8,9");
                sql.execute("DELETE FROM tagged_sink WHERE id >= 7");
                sql.execute("PURGE BINARY LOGS TO '" + file + "'");
                try (ResultSet purged = sql.executeQuery("SELECT @@GLOBAL.gtid_purged")) {
                    Assertions.assertTrue(purged.next());
                    Assertions.assertFalse(purged.getString(1).isEmpty());
                    if (!legacy) {
                        Assertions.assertTrue(purged.getString(1).contains(":blue:1:green:1"));
                    }
                }
                sql.execute("SET SESSION gtid_next='AUTOMATIC:idle'");
                sql.execute("INSERT INTO tagged_source VALUES (13)");
                insertTaggedBatch(sql, 10);
                runTaggedJob(container, sql, variables, checkpoint, "4,5,6,7,8,9,10,11,12,13");
            }
        }
    }

    private static void insertTaggedBatch(Statement sql, int id) throws SQLException {
        for (String mode : Arrays.asList("AUTOMATIC:blue", "AUTOMATIC:green", "AUTOMATIC")) {
            sql.execute("SET SESSION gtid_next='" + mode + "'");
            sql.execute("INSERT INTO tagged_source VALUES (" + id++ + ")");
        }
    }

    private static String runTaggedJob(
            TestContainer container,
            Statement sql,
            List<String> variables,
            String checkpoint,
            String expected)
            throws Exception {
        String conf = "/mysqlcdc_tagged_checkpoint.conf";
        String job = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> future =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return checkpoint == null
                                        ? container.executeJob(
                                                conf, job, variables.toArray(new String[0]))
                                        : container.restoreJobWithCheckpoint(
                                                conf, checkpoint, job, variables);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        try {
            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(() -> assertTaggedRows(sql, expected));
            long count = container.getCompletedCheckpointCount(job);
            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .until(() -> container.getCompletedCheckpointCount(job) > count);
        } finally {
            container.stopJob(job);
        }
        Assertions.assertEquals(0, future.get(2, TimeUnit.MINUTES).getExitCode());
        assertTaggedRows(sql, expected);
        return job;
    }

    private static void assertTaggedRows(Statement sql, String expected) throws SQLException {
        try (ResultSet rows =
                sql.executeQuery("SELECT GROUP_CONCAT(id ORDER BY id) FROM tagged_sink")) {
            Assertions.assertTrue(rows.next());
            Assertions.assertEquals(expected, rows.getString(1));
        }
    }
}
