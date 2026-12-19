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

package org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking;

import com.microsoft.sqlserver.jdbc.ISQLServerConnection;
import com.microsoft.sqlserver.jdbc.SQLServerDataSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Owns a single read-only transaction for catalog inspection or one synchronization cycle.
 *
 * <p>Statements, socket reads and snapshot lifetime have separate finite budgets. Only one worker
 * uses the connection, so the processing thread can checkpoint without holding a JDBC lock.
 */
final class SqlServerCtDatabase implements AutoCloseable {
    private final SqlServerCtConfig config;
    private final AtomicReference<Connection> active = new AtomicReference<>();
    private volatile boolean cancelled;
    private long deadline;

    SqlServerCtDatabase(SqlServerCtConfig config) {
        this.config = config;
    }

    /**
     * Applies Microsoft's SNAPSHOT isolation before the first statement starts the transaction.
     *
     * <p>Each later CT statement uses this same connection until all rows have been published.
     */
    void begin() throws SQLException {
        deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.snapshotTimeout);
        check();
        SQLServerDataSource dataSource = new SQLServerDataSource();
        dataSource.setServerName(config.host);
        dataSource.setPortNumber(config.port);
        dataSource.setDatabaseName(config.database);
        dataSource.setApplicationName("Apache-SeaTunnel-SqlServerChangeTracking");
        dataSource.setEncrypt(true);
        dataSource.setTrustServerCertificate(config.trustCertificate);
        dataSource.setResponseBuffering("adaptive");
        dataSource.setSendTimeAsDatetime(false);
        dataSource.setSocketTimeout(Math.min(config.socketTimeout, config.snapshotTimeout));
        dataSource.setCancelQueryTimeout(5);
        dataSource.setLoginTimeout(Math.min(config.loginTimeout, secondsLeft()));

        Connection connection = dataSource.getConnection(config.username, config.password);
        active.set(connection);
        try {
            check();
            checkSnapshotEnabled();
            connection.setTransactionIsolation(ISQLServerConnection.TRANSACTION_SNAPSHOT);
            connection.setAutoCommit(false);
            check();
        } catch (SQLException | RuntimeException error) {
            abortActive();
            throw error;
        }
    }

    private void checkSnapshotEnabled() throws SQLException {
        try (PreparedStatement statement =
                        statement(
                                "SELECT snapshot_isolation_state FROM sys.databases WHERE database_id=DB_ID()");
                ResultSet row = statement.executeQuery()) {
            if (!row.next() || row.getInt(1) != 1) {
                throw failure("require ALLOW_SNAPSHOT_ISOLATION ON in the source database");
            }
        }
    }

    PreparedStatement statement(String sql) throws SQLException {
        check();
        Connection connection = active.get();
        if (connection == null) {
            throw failure("snapshot is unavailable");
        }
        PreparedStatement statement = connection.prepareStatement(sql);
        try {
            statement.setQueryTimeout(Math.min(config.queryTimeout, secondsLeft()));
            return statement;
        } catch (SQLException failure) {
            statement.close();
            throw failure;
        }
    }

    void check() throws SQLException {
        if (cancelled || Thread.currentThread().isInterrupted()) {
            throw failure("snapshot read canceled");
        }
        if (deadline - System.nanoTime() <= 0) {
            throw failure("snapshot_timeout_ms expired");
        }
    }

    private int secondsLeft() throws SQLException {
        check();
        long remaining = deadline - System.nanoTime();
        return (int)
                Math.max(
                        1,
                        (remaining + TimeUnit.SECONDS.toNanos(1) - 1)
                                / TimeUnit.SECONDS.toNanos(1));
    }

    long version() throws SQLException {
        String sql = "SELECT CHANGE_TRACKING_CURRENT_VERSION()";
        try (PreparedStatement statement = statement(sql);
                ResultSet row = statement.executeQuery()) {
            if (!row.next()) {
                throw failure("current Change Tracking version returned no row");
            }
            long version = row.getLong(1);
            if (row.wasNull() || version < 0) {
                throw failure("Change Tracking must be enabled on the database");
            }
            check();
            return version;
        }
    }

    /**
     * Closes a completed read transaction before the reader advances its watermark.
     *
     * <p>A failed commit or canceled session leaves the previous completed watermark unchanged.
     */
    void complete() throws SQLException {
        check();
        Connection connection = active.get();
        if (connection == null) {
            throw failure("snapshot is unavailable");
        }
        try (Connection owned = connection) {
            owned.commit();
            check();
        } finally {
            active.compareAndSet(connection, null);
        }
    }

    /**
     * Cancels the active server connection without acquiring the reader's progress lock.
     *
     * <p>The driver's abort closes the socket and rolls back any incomplete read transaction.
     */
    @Override
    public void close() {
        cancelled = true;
        abortActive();
    }

    private void abortActive() {
        Connection connection = active.getAndSet(null);
        if (connection != null) {
            try {
                connection.abort(
                        cleanup -> {
                            Thread thread = new Thread(cleanup, "seatunnel-sqlserver-ct-close");
                            thread.setDaemon(true);
                            thread.start();
                        });
            } catch (SQLException | SecurityException ignored) {
                // The finite driver timeouts also bound a connection if abort itself fails.
            }
        }
    }

    static Failure failure(String detail) {
        return new Failure(detail);
    }

    static Failure sanitized(String phase, SQLException original) {
        if (original instanceof Failure) {
            return (Failure) original;
        }
        String sqlState = original.getSQLState();
        String suffix =
                sqlState == null || !sqlState.matches("[0-9A-Z]{5}")
                        ? ""
                        : ", SQLState " + sqlState;
        return failure(phase + " failed (vendor code " + original.getErrorCode() + suffix + ")");
    }

    /**
     * Carries actionable connector text without credential, SQL or server exception contents.
     *
     * <p>Only these failures can be attached to the job as a cause.
     */
    static final class Failure extends SQLException {
        private static final long serialVersionUID = 1L;

        Failure(String detail) {
            super(detail);
        }
    }
}
