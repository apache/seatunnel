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

package org.apache.seatunnel.connectors.seatunnel.jdbc.sink;

import org.apache.seatunnel.shade.com.zaxxer.hikari.HikariDataSource;

import org.apache.seatunnel.api.sink.MultiTableResourceManager;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.mysql.MysqlDialect;
import org.apache.seatunnel.e2e.common.TestSuiteBase;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.images.PullPolicy;

import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcConnectionPoolEvictionIT extends TestSuiteBase {

    @Test
    void replacesPooledSessionsAndCommitsEachBatchOnTheReplacement() throws Exception {
        try (MySQLContainer<?> mysql =
                new MySQLContainer<>("mysql:8.0.43")
                        .withUsername("root")
                        // AbstractJdbcIT can remove this image earlier in the same test JVM.
                        .withImagePullPolicy(PullPolicy.alwaysPull())) {
            mysql.start();
            try (Connection admin = mysql.createConnection("");
                    Statement statement = admin.createStatement()) {
                statement.execute(
                        "CREATE TABLE events (id INT PRIMARY KEY, payload VARCHAR(32) NOT NULL,"
                                + " writer_id BIGINT NOT NULL)");
                verifyEviction(mysql, statement);
            }
        }
    }

    private void verifyEviction(MySQLContainer<?> mysql, Statement admin) throws Exception {
        JdbcSinkWriter writer = createWriter(mysql);
        MultiTableResourceManager<ConnectionPoolManager> resources =
                writer.initMultiTableResourceManager(1, 1);
        ConnectionPoolManager manager = resources.getSharedResource().orElseThrow();
        try (HikariDataSource pool = manager.getConnectionPool()) {
            pool.setMinimumIdle(0);
            assertEquals(1, pool.getMaximumPoolSize());
            writer.setMultiTableResourceManager(resources, 0);
            try {
                long first = connectionId(manager.getConnection(0));
                writeBatch(writer, 1);
                assertCommittedRows(admin, first);

                // Keep the session live. A plain close followed by an immediate borrow from this
                // one-slot pool would hand back the same MySQL session.
                long second = connectionId(writer.connectionProvider.reestablishConnection());
                assertNotEquals(first, second);
                writer.outputFormat.updateExecutor(false);
                writeBatch(writer, 3);
                assertCommittedRows(admin, first, second);

                // Inspect the very first borrow after KILL. A second lookup could repair a dead
                // connection returned within Hikari's 500 ms validation bypass window.
                admin.execute("KILL CONNECTION " + second);
                long third = connectionId(manager.getConnection(0));
                assertNotEquals(second, third);
                writer.outputFormat.updateExecutor(false);
                writeBatch(writer, 5);
                assertCommittedRows(admin, first, second, third);
            } finally {
                writer.close();
            }
        }
    }

    private JdbcSinkWriter createWriter(MySQLContainer<?> mysql) {
        JdbcConnectionConfig connection =
                JdbcConnectionConfig.builder()
                        .url(mysql.getJdbcUrl())
                        .driverName(mysql.getDriverClassName())
                        .username(mysql.getUsername())
                        .password(mysql.getPassword())
                        .autoCommit(false)
                        .maxRetries(0)
                        .build();
        JdbcSinkConfig sink =
                JdbcSinkConfig.builder()
                        .jdbcConnectionConfig(connection)
                        .simpleSql(
                                "INSERT INTO events (id, payload, writer_id) VALUES (?, ?, CONNECTION_ID())")
                        .build();
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 0, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "payload", BasicType.STRING_TYPE, 32, false, null, null))
                        .build();
        return new JdbcSinkWriter(
                TablePath.of(mysql.getDatabaseName(), "events"),
                new MysqlDialect(),
                sink,
                schema,
                null,
                0);
    }

    private void writeBatch(JdbcSinkWriter writer, int firstId) throws IOException {
        for (int id = firstId; id < firstId + 2; id++) {
            writer.write(new SeaTunnelRow(new Object[] {id, "payload-" + id}));
        }
        writer.prepareCommit();
    }

    private long connectionId(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("SELECT CONNECTION_ID()")) {
            assertTrue(result.next());
            return result.getLong(1);
        }
    }

    private void assertCommittedRows(Statement admin, long... sessions) throws SQLException {
        try (ResultSet rows =
                admin.executeQuery("SELECT id, payload, writer_id FROM events ORDER BY id")) {
            for (int id = 1; id <= sessions.length * 2; id++) {
                assertTrue(rows.next(), "Missing committed row " + id);
                assertEquals(id, rows.getInt("id"));
                assertEquals("payload-" + id, rows.getString("payload"));
                assertEquals(sessions[(id - 1) / 2], rows.getLong("writer_id"));
            }
            assertFalse(rows.next(), "Unexpected additional rows");
        }
    }
}
