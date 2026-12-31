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

package io.debezium.connector.oracle.logminer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleStreamingChangeEventSourceMetrics;
import io.debezium.connector.oracle.Scn;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.util.DelayStrategy;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

class LogMinerStreamingChangeEventSourceTest {

    private static final Scn START_SCN = Scn.valueOf(1_000_000);
    private static final Scn PREV_END_SCN = Scn.valueOf(1_000_000);
    // More than the default gap size min (1000000) above PREV_END_SCN, so the gap check runs
    private static final Scn CURRENT_SCN = Scn.valueOf(3_000_000);
    private static final int BATCH_SIZE = 20_000;
    private static final Scn TOP_SCN = START_SCN.add(Scn.valueOf(BATCH_SIZE));

    private OracleConnection connection;
    private ResultSet resultSet;
    private LogMinerStreamingChangeEventSource source;

    @BeforeEach
    void setUp() throws SQLException {
        OracleConnectorConfig config = mock(OracleConnectorConfig.class);
        when(config.getLogMiningScnGapDetectionGapSizeMin()).thenReturn(1_000_000);
        when(config.getLogMiningScnGapDetectionTimeIntervalMaxMs()).thenReturn(20_000);
        OracleStreamingChangeEventSourceMetrics metrics =
                mock(OracleStreamingChangeEventSourceMetrics.class);
        when(metrics.getBatchSize()).thenReturn(BATCH_SIZE);

        // Real Debezium methods, so the old OracleConnection#getScnToTimestamp would run its own
        // result mapper against the result set below
        connection = mock(OracleConnection.class, withSettings().defaultAnswer(CALLS_REAL_METHODS));
        doReturn(CURRENT_SCN).when(connection).getCurrentScn();

        // What ojdbc 23 does for a TIMESTAMP column read as OffsetDateTime
        resultSet = mock(ResultSet.class);
        when(resultSet.getObject(anyInt(), eq(OffsetDateTime.class)))
                .thenThrow(new SQLException("ORA-18716: {0} not in any time zone.DATE"));

        source =
                new LogMinerStreamingChangeEventSource(
                        config, connection, null, null, null, null, Configuration.empty(), metrics);
    }

    @Test
    void testScnGapReadsTimestampWithoutOffsetDateTime() throws SQLException {
        // Both queries return one row each; the SCN times are 1 s apart, below the 20 s max
        when(resultSet.next()).thenReturn(true, true);
        when(resultSet.getTimestamp(eq(1), any(Calendar.class)))
                .thenReturn(
                        Timestamp.valueOf("2026-12-08 10:00:00"),
                        Timestamp.valueOf("2026-12-08 10:00:01"));
        returnRowsFromResultSet();

        Assertions.assertEquals(
                CURRENT_SCN, source.calculateEndScn(connection, START_SCN, PREV_END_SCN));
    }

    @Test
    void testScnGapWithLongTimeDeltaUsesTopScn() throws SQLException {
        when(resultSet.next()).thenReturn(true, true);
        when(resultSet.getTimestamp(eq(1), any(Calendar.class)))
                .thenReturn(
                        Timestamp.valueOf("2026-12-08 10:00:00"),
                        Timestamp.valueOf("2026-12-08 10:01:00"));
        returnRowsFromResultSet();

        Assertions.assertEquals(
                TOP_SCN, source.calculateEndScn(connection, START_SCN, PREV_END_SCN));
    }

    @Test
    void testScnGapWithoutRowUsesTopScn() throws SQLException {
        when(resultSet.next()).thenReturn(false);
        returnRowsFromResultSet();

        Assertions.assertEquals(
                TOP_SCN, source.calculateEndScn(connection, START_SCN, PREV_END_SCN));
    }

    @Test
    void testScnGapWithInvalidScnErrorUsesTopScn() throws SQLException {
        doThrow(new SQLException("ORA-08181: specified number is not a valid system change number"))
                .when(connection)
                .queryAndMap(anyString(), any(JdbcConnection.ResultSetMapper.class));

        Assertions.assertEquals(
                TOP_SCN, source.calculateEndScn(connection, START_SCN, PREV_END_SCN));
    }

    @Test
    void testScnGapRethrowsOtherSqlErrors() throws SQLException {
        SQLException error = new SQLException("ORA-01031: insufficient privileges");
        doThrow(error)
                .when(connection)
                .queryAndMap(anyString(), any(JdbcConnection.ResultSetMapper.class));

        Assertions.assertSame(
                error,
                Assertions.assertThrows(
                        SQLException.class,
                        () -> source.calculateEndScn(connection, START_SCN, PREV_END_SCN)));
    }

    @Test
    void testDuplicateLogFileFailsWithoutRetry() throws SQLException {
        FakeLogMiner logMiner = new FakeLogMiner(logSwitchDuringQuery(), logsSettled());

        SQLException error =
                Assertions.assertThrows(
                        SQLException.class, () -> setLogFilesForMining(logMiner.connection()));
        Assertions.assertEquals(1289, error.getErrorCode());
    }

    @Test
    void testDuplicateLogFileFromLogSwitchIsReadAgain() throws SQLException {
        FakeLogMiner logMiner = new FakeLogMiner(logSwitchDuringQuery(), logsSettled());
        OracleConnection oracleConnection = logMiner.connection();

        List<LogFile> logs =
                LogMinerStreamingChangeEventSource.retryOnDuplicateLogFile(
                        () -> setLogFilesForMining(oracleConnection), 5, DelayStrategy.none());

        Assertions.assertEquals(2, logMiner.queries);
        // The first attempt added both archives, then Oracle rejected group_4
        Assertions.assertEquals(
                Arrays.asList("arch_2_575", "arch_2_576", "arch_2_575", "arch_2_576", "group_4"),
                logMiner.addedFiles);
        // The retry removed the logs of the first attempt, so each log is in the session once
        Assertions.assertEquals(
                Arrays.asList("arch_2_575", "arch_2_576", "group_4"),
                new ArrayList<>(logMiner.sessionLogs));
        Assertions.assertEquals(
                Arrays.asList("arch_2_575", "arch_2_576", "group_4"),
                logs.stream().map(LogFile::getFileName).collect(Collectors.toList()));
    }

    @Test
    void testDuplicateLogFileStillFailsAfterAllRetries() throws SQLException {
        FakeLogMiner logMiner =
                new FakeLogMiner(
                        logSwitchDuringQuery(), logSwitchDuringQuery(), logSwitchDuringQuery());
        OracleConnection oracleConnection = logMiner.connection();

        SQLException error =
                Assertions.assertThrows(
                        SQLException.class,
                        () ->
                                LogMinerStreamingChangeEventSource.retryOnDuplicateLogFile(
                                        () -> setLogFilesForMining(oracleConnection),
                                        2,
                                        DelayStrategy.none()));
        Assertions.assertEquals(1289, error.getErrorCode());
        Assertions.assertEquals(3, logMiner.queries);
    }

    @Test
    void testOtherLogFileErrorsAreNotRetried() {
        SQLException error = new SQLException("ORA-01031: insufficient privileges", "42000", 1031);
        AtomicInteger attempts = new AtomicInteger();

        Assertions.assertSame(
                error,
                Assertions.assertThrows(
                        SQLException.class,
                        () ->
                                LogMinerStreamingChangeEventSource.retryOnDuplicateLogFile(
                                        () -> {
                                            attempts.incrementAndGet();
                                            throw error;
                                        },
                                        5,
                                        DelayStrategy.none())));
        Assertions.assertEquals(1, attempts.get());
    }

    @Test
    void testInterruptStopsDuplicateLogFileRetries() {
        SQLException error =
                new SQLException("ORA-01289: cannot add duplicate logfile", null, 1289);
        AtomicInteger attempts = new AtomicInteger();

        try {
            Assertions.assertSame(
                    error,
                    Assertions.assertThrows(
                            SQLException.class,
                            () ->
                                    LogMinerStreamingChangeEventSource.retryOnDuplicateLogFile(
                                            () -> {
                                                attempts.incrementAndGet();
                                                Thread.currentThread().interrupt();
                                                throw error;
                                            },
                                            5,
                                            DelayStrategy.exponential(1, 2))));
            Assertions.assertEquals(1, attempts.get());
            Assertions.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            // Clear the flag so that it does not reach the next test
            Thread.interrupted();
        }
    }

    @Test
    void testDuplicateLogFileIsRecognizedByMessage() {
        Assertions.assertTrue(
                LogMinerStreamingChangeEventSource.isDuplicateLogFileError(
                        new SQLException("ORA-01289: cannot add duplicate logfile group_4")));
        Assertions.assertFalse(
                LogMinerStreamingChangeEventSource.isDuplicateLogFileError(
                        new SQLException("ORA-01291: missing logfile")));
    }

    private static List<LogFile> setLogFilesForMining(OracleConnection oracleConnection)
            throws SQLException {
        return LogMinerHelper.setLogFilesForMining(
                oracleConnection,
                START_SCN,
                Duration.ZERO,
                false,
                null,
                0,
                Duration.ofMillis(1),
                Duration.ofMillis(2));
    }

    /**
     * Like the trace in issue 14087: the log query still lists group_4 as the CURRENT log of thread
     * 2 with sequence 574, but the logs switched while the query ran and group_4 already holds
     * sequence 576, whose archived copy is listed too. Debezium only drops an archive with the same
     * sequence as an online log, so it adds the same log twice.
     */
    private static LogRound logSwitchDuringQuery() {
        LogRound round = new LogRound();
        round.rows.add(archive("arch_2_575", 999_000, 1_000_500, 575));
        round.rows.add(archive("arch_2_576", 1_000_500, 1_001_000, 576));
        round.rows.add(currentOnline("group_4", 998_000, 574));
        round.logIdentity.put("group_4", "2/576");
        round.logIdentity.put("arch_2_576", "2/576");
        return round;
    }

    /** The same logs once the switches are over: group_4 holds sequence 577. */
    private static LogRound logsSettled() {
        LogRound round = new LogRound();
        round.rows.add(archive("arch_2_575", 999_000, 1_000_500, 575));
        round.rows.add(archive("arch_2_576", 1_000_500, 1_001_000, 576));
        round.rows.add(currentOnline("group_4", 1_001_000, 577));
        return round;
    }

    private static String[] archive(String name, long firstScn, long nextScn, int sequence) {
        return new String[] {
            name,
            String.valueOf(firstScn),
            String.valueOf(nextScn),
            "A",
            "ARCHIVED",
            String.valueOf(sequence),
            "2"
        };
    }

    private static String[] currentOnline(String name, long firstScn, int sequence) {
        return new String[] {
            name, String.valueOf(firstScn), null, "CURRENT", "ONLINE", String.valueOf(sequence), "2"
        };
    }

    /** One answer of the log query, and which log each file name holds at that moment. */
    private static final class LogRound {
        // file name, first SCN, next SCN, status, type, sequence, thread
        private final List<String[]> rows = new ArrayList<>();
        private final Map<String, String> logIdentity = new HashMap<>();
    }

    /**
     * The parts of LogMiner that Debezium's setLogFilesForMining uses: the log query, the logs of
     * the session (V$LOGMNR_LOGS), ADD_LOGFILE, which rejects a log that is already in the session
     * with ORA-01289, and REMOVE_LOGFILE.
     */
    private static final class FakeLogMiner {
        private final List<LogRound> rounds;
        private final Set<String> sessionLogs = new LinkedHashSet<>();
        private final List<String> addedFiles = new ArrayList<>();
        private int queries;

        private FakeLogMiner(LogRound... rounds) {
            this.rounds = Arrays.asList(rounds);
        }

        private LogRound currentRound() {
            return rounds.get(Math.max(queries - 1, 0));
        }

        private OracleConnection connection() throws SQLException {
            Connection jdbc = mock(Connection.class);
            when(jdbc.prepareStatement(anyString()))
                    .thenAnswer(invocation -> sessionLogsStatement());
            when(jdbc.prepareCall(anyString()))
                    .thenAnswer(invocation -> logFileCall(invocation.getArgument(0)));

            OracleConnection oracleConnection = mock(OracleConnection.class);
            when(oracleConnection.connection(anyBoolean())).thenReturn(jdbc);
            doAnswer(
                            invocation -> {
                                queries++;
                                invocation
                                        .<JdbcConnection.ResultSetConsumer>getArgument(1)
                                        .accept(rows(currentRound().rows));
                                return oracleConnection;
                            })
                    .when(oracleConnection)
                    .query(anyString(), any(JdbcConnection.ResultSetConsumer.class));
            return oracleConnection;
        }

        private PreparedStatement sessionLogsStatement() throws SQLException {
            List<String[]> rows = new ArrayList<>();
            sessionLogs.forEach(name -> rows.add(new String[] {name}));
            ResultSet resultSet = rows(rows);
            PreparedStatement statement = mock(PreparedStatement.class);
            when(statement.executeQuery()).thenReturn(resultSet);
            return statement;
        }

        private CallableStatement logFileCall(String sql) throws SQLException {
            String marker = "LOGFILENAME => '";
            int start = sql.indexOf(marker) + marker.length();
            String fileName = sql.substring(start, sql.indexOf('\'', start));
            CallableStatement statement = mock(CallableStatement.class);
            when(statement.execute())
                    .thenAnswer(
                            invocation -> {
                                if (sql.contains("REMOVE_LOGFILE")) {
                                    sessionLogs.remove(fileName);
                                    return false;
                                }
                                String log = identity(fileName);
                                for (String added : sessionLogs) {
                                    if (identity(added).equals(log)) {
                                        throw new SQLException(
                                                "ORA-01289: cannot add duplicate logfile "
                                                        + fileName,
                                                "99999",
                                                1289);
                                    }
                                }
                                sessionLogs.add(fileName);
                                addedFiles.add(fileName);
                                return false;
                            });
            return statement;
        }

        private String identity(String fileName) {
            return currentRound().logIdentity.getOrDefault(fileName, fileName);
        }
    }

    /** A result set over string columns; getInt reads column 10 (thread) from index 6. */
    private static ResultSet rows(List<String[]> rows) throws SQLException {
        Iterator<String[]> iterator = new ArrayList<>(rows).iterator();
        String[][] current = new String[1][];
        ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.next())
                .thenAnswer(
                        invocation -> {
                            current[0] = iterator.hasNext() ? iterator.next() : null;
                            return current[0] != null;
                        });
        when(resultSet.getString(anyInt()))
                .thenAnswer(invocation -> column(current[0], invocation.getArgument(0)));
        when(resultSet.getInt(10)).thenAnswer(invocation -> Integer.parseInt(current[0][6]));
        return resultSet;
    }

    private static String column(String[] row, int index) {
        if (row.length == 1) {
            return row[0];
        }
        switch (index) {
            case 1:
                return row[0];
            case 2:
                return row[1];
            case 3:
                return row[2];
            case 5:
                return row[3];
            case 6:
                return row[4];
            case 7:
                return row[5];
            default:
                return null;
        }
    }

    private void returnRowsFromResultSet() throws SQLException {
        doAnswer(
                        invocation ->
                                invocation
                                        .<JdbcConnection.ResultSetMapper<?>>getArgument(1)
                                        .apply(resultSet))
                .when(connection)
                .queryAndMap(anyString(), any(JdbcConnection.ResultSetMapper.class));
    }
}
