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

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.util.Calendar;

import static org.mockito.ArgumentMatchers.any;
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
