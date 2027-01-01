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

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSource.Split;

import com.microsoft.sqlserver.jdbc.SQLServerDataSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Exercises the packaged driver's live snapshot at a controlled source publication boundary.
 *
 * <p>The probe uses the same SQL Server as the Zeta jobs. It complements their real savepoints with
 * a deterministic 32/33 row cut and does not mock JDBC.
 */
public final class SqlServerCtReplayProbe {
    private SqlServerCtReplayProbe() {}

    /**
     * Compares a continuation in the original transaction with a restore in a new transaction.
     *
     * <p>Statements issued by a separate database session commit between the two pages.
     */
    public static void main(String[] args) throws Exception {
        long baseline = Long.parseLong(args[4]);
        long firstUpper = Long.parseLong(args[5]);
        Map<String, Object> options = new HashMap<>();
        options.put("host", args[0]);
        options.put("database", args[1]);
        options.put("username", args[2]);
        options.put("password", args[3]);
        options.put("trust_server_certificate", true);
        options.put("scan_once", true);
        options.put("page_size", 32);
        options.put(
                "table_groups",
                List.of(
                        Map.of(
                                "schema",
                                "dbo",
                                "table_pattern",
                                "change_feed",
                                "initial_version",
                                baseline)));
        SqlServerCtConfig config = new SqlServerCtConfig(ReadonlyConfig.fromMap(options));
        SqlServerCtCatalog.Metadata metadata;
        try (SqlServerCtDatabase catalog = new SqlServerCtDatabase(config)) {
            metadata = SqlServerCtCatalog.discover(config, catalog);
        }
        SqlServerCtTable table = metadata.tables.get(0);
        SeaTunnelRowType schema = table.catalog.getSeaTunnelRowType();
        Split initial = new Split(metadata.scope, List.of(baseline), false);
        Split saved;
        Split terminal;
        Rows first = new Rows();
        Context done = new Context();
        long secondUpper;
        try (SqlServerCtReader reader = opened(config, metadata, done)) {
            reader.addSplits(List.of(initial));
            waitForRows(reader, first, 32);
            for (int index = 0; index < 32; index++) {
                assertRow(
                        first.rows.get(index),
                        schema,
                        index + 1,
                        RowKind.UPDATE_AFTER,
                        "U",
                        "version one",
                        firstUpper);
            }
            saved = roundTrip(reader.snapshotState(10L).get(0));
            require(
                    saved.baselines.equals(List.of(baseline)) && !saved.finished,
                    "an in-flight page never advances its checkpoint watermark");
            String rawState = new String(serialize(saved), StandardCharsets.ISO_8859_1);
            require(
                    !rawState.contains(args[3]) && !rawState.contains("version one"),
                    "checkpoint contains neither a credential nor a provider row");

            secondUpper = mutate(args);
            require(secondUpper > firstUpper, "concurrent writes advanced the native version");
            awaitEnd(reader, first, done);
            require(first.rows.size() == 33, "the existing transaction produced its remaining row");
            assertRow(
                    first.rows.get(32),
                    schema,
                    33,
                    RowKind.UPDATE_AFTER,
                    "U",
                    "version one",
                    firstUpper);
            terminal = roundTrip(reader.snapshotState(11L).get(0));
            require(
                    terminal.finished && terminal.baselines.equals(List.of(firstUpper)),
                    "completed snapshot watermark is the fixed upper version, not the newer commit");
        }

        Context restored = new Context();
        Rows replay = new Rows();
        try (SqlServerCtReader reader = opened(config, metadata, restored)) {
            reader.addSplits(List.of(saved));
            awaitEnd(reader, replay, restored);
            require(replay.rows.size() == 33, "restore safely re-reads the incomplete snapshot");
            for (int index = 0; index < 30; index++) {
                assertRow(
                        replay.rows.get(index),
                        schema,
                        index + 3,
                        RowKind.UPDATE_AFTER,
                        "U",
                        "version one",
                        firstUpper);
            }
            assertRow(
                    replay.rows.get(30),
                    schema,
                    1,
                    RowKind.UPDATE_AFTER,
                    "U",
                    "version two",
                    secondUpper);
            assertRow(replay.rows.get(31), schema, 2, RowKind.DELETE, "D", null, secondUpper);
            assertRow(
                    replay.rows.get(32),
                    schema,
                    33,
                    RowKind.UPDATE_AFTER,
                    "U",
                    "version two",
                    secondUpper);
            require(
                    reader.snapshotState(12L).get(0).baselines.equals(List.of(secondUpper)),
                    "replay advances the watermark only after all new net changes are emitted");
        }

        Context complete = new Context();
        try (SqlServerCtReader reader = opened(config, metadata, complete)) {
            reader.addSplits(List.of(terminal));
            Rows noRows = new Rows();
            reader.pollNext(noRows);
            require(
                    complete.done && noRows.rows.isEmpty(),
                    "terminal restores skip subsequent changes");
        }
        Context unassigned = new Context();
        try (SqlServerCtReader reader = opened(config, metadata, unassigned)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    unassigned.done && reader.snapshotState(13L).isEmpty(),
                    "unassigned terminal read is empty");
        }
        try (SqlServerCtReader reader = opened(config, metadata, new Context())) {
            reader.cancel();
            reader.addSplits(List.of(initial));
            Rows ignored = new Rows();
            reader.pollNext(ignored);
            require(ignored.rows.isEmpty(), "a canceled reader cannot publish a late result");
        }
        verifyBlockedReads(args, options, config, metadata, initial);
    }

    private static void verifyBlockedReads(
            String[] args,
            Map<String, Object> options,
            SqlServerCtConfig config,
            SqlServerCtCatalog.Metadata metadata,
            Split initial)
            throws Exception {
        try (Connection lock = connection(args);
                Connection monitor = connection(args);
                Statement hold = lock.createStatement()) {
            lock.setAutoCommit(false);
            int blockingSession;
            try (ResultSet session = hold.executeQuery("SELECT @@SPID")) {
                require(session.next(), "fixture can identify its own SQL connection");
                blockingSession = session.getInt(1);
            }
            hold.setQueryTimeout(10);
            // Snapshot reads still acquire schema stability locks on the tracked table.
            hold.executeUpdate("ALTER TABLE dbo.change_feed ADD fixture_lock_column int NULL");
            try {
                try (SqlServerCtReader reader = opened(config, metadata, new Context())) {
                    Rows rows = new Rows();
                    reader.addSplits(List.of(initial));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                    while (!blocked(monitor, blockingSession) && deadline - System.nanoTime() > 0) {
                        reader.pollNext(rows);
                        Thread.sleep(20L);
                    }
                    require(
                            blocked(monitor, blockingSession),
                            "test observes an active blocked native SQL request");
                    reader.cancel();
                    long release = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (blocked(monitor, blockingSession) && release - System.nanoTime() > 0) {
                        Thread.sleep(20L);
                    }
                    require(
                            !blocked(monitor, blockingSession) && rows.rows.isEmpty(),
                            "cancel releases the blocked connection without publishing rows");
                }
                Map<String, Object> bounded = new HashMap<>(options);
                bounded.put("snapshot_timeout_ms", 3500);
                SqlServerCtConfig timing = new SqlServerCtConfig(ReadonlyConfig.fromMap(bounded));
                try (SqlServerCtReader reader = opened(timing, metadata, new Context())) {
                    Rows rows = new Rows();
                    reader.addSplits(List.of(initial));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                    boolean failed = false;
                    while (deadline - System.nanoTime() > 0) {
                        try {
                            reader.pollNext(rows);
                        } catch (IOException timeout) {
                            require(
                                    timeout.getMessage().contains("snapshot_timeout_ms")
                                            || timeout.getMessage()
                                                    .contains("snapshot query failed"),
                                    "finite snapshot budget produces only a sanitized timeout");
                            failed = true;
                            break;
                        }
                        Thread.sleep(20L);
                    }
                    require(
                            failed && rows.rows.isEmpty(),
                            "blocked query hits the native or engine deadline without emitting a prefix");
                }
            } finally {
                lock.rollback();
            }
        }
    }

    private static boolean blocked(Connection monitor, int session) throws Exception {
        try (PreparedStatement query =
                monitor.prepareStatement(
                        "SELECT COUNT(*) FROM sys.dm_exec_requests r INNER JOIN sys.dm_exec_sessions s "
                                + "ON r.session_id=s.session_id WHERE r.blocking_session_id=? "
                                + "AND s.program_name='Apache-SeaTunnel-SqlServerChangeTracking'")) {
            query.setInt(1, session);
            try (ResultSet rows = query.executeQuery()) {
                require(rows.next(), "block detection returns one count");
                return rows.getInt(1) > 0;
            }
        }
    }

    private static long mutate(String[] args) throws Exception {
        try (Connection connection = connection(args);
                Statement statement = connection.createStatement()) {
            connection.setAutoCommit(false);
            statement.setQueryTimeout(10);
            statement.executeUpdate(
                    "UPDATE dbo.change_feed SET label=N'version two' WHERE id IN (1,33)");
            statement.executeUpdate("DELETE FROM dbo.change_feed WHERE id=2");
            connection.commit();
            try (ResultSet result =
                    statement.executeQuery("SELECT CHANGE_TRACKING_CURRENT_VERSION()")) {
                require(result.next(), "concurrent writer can read its committed version");
                return result.getLong(1);
            }
        }
    }

    private static Connection connection(String[] args) throws Exception {
        SQLServerDataSource dataSource = new SQLServerDataSource();
        dataSource.setServerName(args[0]);
        dataSource.setDatabaseName(args[1]);
        dataSource.setEncrypt(true);
        dataSource.setTrustServerCertificate(true);
        dataSource.setLoginTimeout(10);
        dataSource.setSocketTimeout(20000);
        return dataSource.getConnection(args[2], args[3]);
    }

    private static void assertRow(
            SeaTunnelRow row,
            SeaTunnelRowType schema,
            int expectedKey,
            RowKind kind,
            String operation,
            String payload,
            long version) {
        require(row.getRowKind() == kind, "RowKind matches native change operation");
        require(
                Integer.valueOf(expectedKey).equals(row.getField(schema.indexOf("id"))),
                "primary key is exact");
        require(
                operation.equals(row.getField(schema.indexOf("SYS_CHANGE_OPERATION"))),
                "native operation is preserved");
        require(
                Long.valueOf(version).equals(row.getField(schema.indexOf("SYS_CHANGE_VERSION"))),
                "change version is exact");
        Object data = row.getField(schema.indexOf("label"));
        require(
                payload == null ? data == null : payload.equals(data),
                "snapshot row data is exact");
    }

    private static SqlServerCtReader opened(
            SqlServerCtConfig config, SqlServerCtCatalog.Metadata metadata, Context context) {
        SqlServerCtReader reader =
                new SqlServerCtReader(config, metadata.tables, metadata.scope, context);
        reader.open();
        return reader;
    }

    private static void waitForRows(SqlServerCtReader reader, Rows rows, int count)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (rows.rows.size() < count && deadline - System.nanoTime() > 0) {
            reader.pollNext(rows);
            Thread.sleep(5L);
        }
        require(
                rows.rows.size() == count,
                "publication pauses at the requested deterministic boundary");
    }

    private static void awaitEnd(SqlServerCtReader reader, Rows rows, Context context)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!context.done && deadline - System.nanoTime() > 0) {
            reader.pollNext(rows);
            Thread.sleep(5L);
        }
        require(context.done, "a completed bounded snapshot terminates");
    }

    private static byte[] serialize(Split split) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream writer = new ObjectOutputStream(bytes)) {
            writer.writeObject(split);
        }
        return bytes.toByteArray();
    }

    private static Split roundTrip(Split split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (Split) input.readObject();
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    /**
     * Collects exact source rows while providing the engine-compatible checkpoint lock.
     *
     * <p>The probe can pause publication independently of its database connection.
     */
    private static final class Rows implements Collector<SeaTunnelRow> {
        final List<SeaTunnelRow> rows = new ArrayList<>();
        private final Object lock = new Object();

        @Override
        public void collect(SeaTunnelRow row) {
            rows.add(row);
        }

        @Override
        public Object getCheckpointLock() {
            return lock;
        }
    }

    /**
     * Records bounded completion for the packaged reader without creating a mock SQL source.
     *
     * <p>The native snapshot and its data are still served by the fixture SQL Server.
     */
    private static final class Context implements SourceReader.Context {
        boolean done;

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public void sendSplitRequest() {}

        @Override
        public void signalNoMoreElement() {
            done = true;
        }

        @Override
        public void sendSourceEventToEnumerator(SourceEvent sourceEvent) {}

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.BOUNDED;
        }

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }
    }
}
