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

package org.apache.seatunnel.connectors.seatunnel.jdbc;

import org.apache.seatunnel.api.sink.MultiTableResourceManager;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcConnectionValidationUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.SimpleJdbcConnectionPoolProviderProxy;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.mysql.MysqlDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.sink.ConnectionPoolManager;
import org.apache.seatunnel.connectors.seatunnel.jdbc.sink.JdbcSinkWriter;
import org.apache.seatunnel.e2e.common.TestSuiteBase;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.images.PullPolicy;

import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises both writers on a single queue, with a separate MySQL session observing commits. */
class JdbcMysqlSharedConnectionIT extends TestSuiteBase {
    private static final TableSchema SCHEMA =
            TableSchema.builder()
                    .columns(
                            Arrays.asList(
                                    PhysicalColumn.of(
                                            "id", BasicType.INT_TYPE, 10L, false, null, "INT"),
                                    PhysicalColumn.of(
                                            "payload",
                                            BasicType.STRING_TYPE,
                                            64L,
                                            false,
                                            null,
                                            "VARCHAR")))
                    .build();

    private final MySQLContainer<?> mysql =
            new MySQLContainer<>("mysql:8.0.43")
                    .withUsername("root")
                    .withImagePullPolicy(PullPolicy.alwaysPull());
    private Connection admin;

    @BeforeAll
    void startDatabase() throws SQLException {
        mysql.start();
        admin = mysql.createConnection("");
        try (Statement statement = admin.createStatement()) {
            statement.execute(
                    "CREATE TABLE table_a (id INT PRIMARY KEY, payload VARCHAR(64) NOT NULL) ENGINE=InnoDB");
            statement.execute("CREATE TABLE table_b LIKE table_a");
        }
    }

    @BeforeEach
    void clearTables() throws SQLException {
        try (Statement statement = admin.createStatement()) {
            statement.execute("TRUNCATE TABLE table_a");
            statement.execute("TRUNCATE TABLE table_b");
        }
    }

    @AfterAll
    void stopDatabase() throws SQLException {
        try {
            if (admin != null) {
                admin.close();
            }
        } finally {
            mysql.stop();
        }
    }

    @Test
    void siblingRefreshesStatementsWithoutClosingHealthyReplacement() throws Exception {
        try (Writers writers = new Writers(true)) {
            writers.checkpoint(1);
            assertCommitted(2);
            long originalId = connectionId(writers.connection());
            kill(originalId);

            writeBatch(writers.a, "table_a", 2);
            Connection replacement = writers.connection();
            long replacementId = connectionId(replacement);
            assertNotEquals(originalId, replacementId);

            writeBatch(writers.b, "table_b", 2);
            // Hikari can return the same physical session on a new lease after a needless close.
            assertSame(replacement, writers.connection());
            assertEquals(replacementId, connectionId(writers.connection()));
            writers.checkpoint(3);
            assertSame(replacement, writers.connection());
            assertEquals(replacementId, connectionId(writers.connection()));
        }
        assertCommitted(6);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void siblingReplacesDeadReplacementAndBothWritersContinue(boolean killDuringValidation)
            throws Exception {
        try (Writers writers = new Writers(true, killDuringValidation)) {
            writers.checkpoint(1);
            assertCommitted(2);
            long originalId = connectionId(writers.connection());
            kill(originalId);
            writeBatch(writers.a, "table_a", 2);
            long replacementId = connectionId(writers.connection());
            assertNotEquals(originalId, replacementId);

            if (!killDuringValidation) {
                kill(replacementId);
            }
            writeBatch(writers.b, "table_b", 2);
            if (killDuringValidation) {
                assertEquals(replacementId, writers.killedDuringValidation);
                assertEquals(1, writers.reconnects);
            }
            Connection third = writers.connection();
            long thirdId = connectionId(third);
            assertNotEquals(replacementId, thirdId);
            writers.checkpoint(3);
            assertSame(third, writers.connection());
            assertEquals(thirdId, connectionId(writers.connection()));
        }
        assertCommitted(6);
    }

    @Test
    void lostUncommittedBatchRejectsSiblingRetryUntilRecovery() throws Exception {
        try (Writers writers = new Writers(false)) {
            writers.checkpoint(1);
            writeBatch(writers.a, "table_a", 2);
            assertTrue(writers.pool.getTransactionStateManager(0).hasPendingOrLostWork());
            assertCommitted(2);
            kill(connectionId(writers.connection()));

            JdbcConnectorException failure =
                    assertThrows(
                            JdbcConnectorException.class,
                            () -> writeBatch(writers.b, "table_b", 2));
            assertTrue(
                    failure.getCause()
                            .getMessage()
                            .contains("Not retrying only the current batch"));
            assertTrue(writers.pool.getTransactionStateManager(0).isPoisoned());
            assertThrows(JdbcConnectorException.class, () -> writers.a.prepareCommit(2));
        }
        assertCommitted(2);

        // Recover only the interval after the completed checkpoint, with a fresh shared pool.
        try (Writers recovered = new Writers(false)) {
            recovered.checkpoint(2);
            assertCommitted(4);
            recovered.checkpoint(3);
        }
        assertCommitted(6);
    }

    private void kill(long connectionId) throws SQLException {
        try (Statement statement = admin.createStatement()) {
            statement.execute("KILL CONNECTION " + connectionId);
        }
    }

    private static long connectionId(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery("SELECT CONNECTION_ID()")) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    private void assertCommitted(int expectedRows) throws SQLException {
        for (String table : Arrays.asList("table_a", "table_b")) {
            try (Statement statement = admin.createStatement();
                    ResultSet rows =
                            statement.executeQuery(
                                    "SELECT id, payload, COUNT(*) FROM "
                                            + table
                                            + " GROUP BY id, payload ORDER BY id")) {
                for (int id = 1; id <= expectedRows; id++) {
                    assertTrue(rows.next(), table + " missing key " + id);
                    assertEquals(id, rows.getInt(1), table);
                    assertEquals(table + "-" + id, rows.getString(2), table);
                    assertEquals(1, rows.getInt(3), table);
                }
                assertFalse(rows.next(), table + " has unexpected rows");
            }
        }
    }

    private static void writeBatch(JdbcSinkWriter writer, String table, int batch)
            throws IOException {
        // The second row triggers a size-based flush without advancing the checkpoint.
        for (int id = 2 * batch - 1; id <= 2 * batch; id++) {
            writer.write(new SeaTunnelRow(new Object[] {id, table + "-" + id}));
        }
    }

    private class Writers implements AutoCloseable {
        private final JdbcSinkWriter a;
        private final JdbcSinkWriter b;
        private final ConnectionPoolManager pool;
        private long killedDuringValidation;
        private int reconnects;

        private Writers(boolean autoCommit) {
            this(autoCommit, false);
        }

        private Writers(boolean autoCommit, boolean killDuringValidation) {
            JdbcConnectionConfig config =
                    JdbcConnectionConfig.builder()
                            .url(mysql.getJdbcUrl())
                            .driverName(mysql.getDriverClassName())
                            .username(mysql.getUsername())
                            .password(mysql.getPassword())
                            .autoCommit(autoCommit)
                            .batchSize(2)
                            .batchIntervalMs(0)
                            .maxRetries(1)
                            .build();
            a = writer(config, "table_a", new MysqlDialect());
            MultiTableResourceManager<ConnectionPoolManager> resources =
                    a.initMultiTableResourceManager(2, 1);
            pool = resources.getSharedResource().get();
            a.setMultiTableResourceManager(resources, 0);
            if (killDuringValidation) {
                b = writer(config, "table_b", new KillDuringValidationDialect());
            } else {
                b = writer(config, "table_b", new MysqlDialect());
                b.setMultiTableResourceManager(resources, 0);
            }
        }

        // A connection killed before flush is normally repaired by the pool's first lookup.
        // Kill it between lookup and the driver's probe as well to exercise explicit reconnect.
        private class KillDuringValidationDialect extends MysqlDialect {
            @Override
            public JdbcConnectionProvider getJdbcConnectionProvider(JdbcConnectionConfig config) {
                return new SimpleJdbcConnectionPoolProviderProxy(pool, config, 0) {
                    @Override
                    public boolean isConnectionValid() throws SQLException {
                        Connection candidate = getConnection();
                        killedDuringValidation = connectionId(candidate);
                        kill(killedDuringValidation);
                        return JdbcConnectionValidationUtils.isConnectionValid(candidate, config);
                    }

                    @Override
                    public Connection reestablishConnection() {
                        reconnects++;
                        return super.reestablishConnection();
                    }
                };
            }
        }

        private JdbcSinkWriter writer(
                JdbcConnectionConfig config, String table, MysqlDialect dialect) {
            JdbcSinkConfig sink =
                    JdbcSinkConfig.builder()
                            .jdbcConnectionConfig(config)
                            .database(mysql.getDatabaseName())
                            .table(table)
                            .build();
            return new JdbcSinkWriter(
                    TablePath.of(mysql.getDatabaseName(), table), dialect, sink, SCHEMA, SCHEMA, 0);
        }

        private void checkpoint(int batch) throws IOException {
            writeBatch(a, "table_a", batch);
            writeBatch(b, "table_b", batch);
            a.prepareCommit(batch);
            b.prepareCommit(batch);
        }

        private Connection connection() {
            // getConnection(0) would validate and potentially repair the slot during an assertion.
            return pool.getConnectionMap().get(0);
        }

        @Override
        public void close() throws IOException {
            try {
                if (pool.getTransactionStateManager(0).isPoisoned()) {
                    assertThrows(JdbcConnectorException.class, a::close);
                    assertThrows(JdbcConnectorException.class, b::close);
                } else {
                    a.close();
                    b.close();
                }
            } finally {
                pool.close();
            }
        }
    }
}
