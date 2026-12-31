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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcTransactionStateManager;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.BufferedBatchStatementExecutor;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.JdbcBatchStatementExecutor;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** Tests JDBC output retry decisions for nested SQLExceptions thrown by batch execution. */
public class JdbcOutputFormatReconnectTest {

    @Test
    public void testFlushRetryShouldReconnectWhenBatchNextExceptionHasConnectionSqlState()
            throws Exception {
        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(connection);
        Mockito.when(provider.getConnection()).thenReturn(connection);
        Mockito.when(provider.reestablishConnection()).thenReturn(connection);

        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(
                        batchException(
                                "batch failed",
                                "HY000",
                                new SQLException("connection dropped", "08006")));

        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));

        outputFormat.flush();

        Assertions.assertEquals(2, executor.prepareStatementsCalls);
        Assertions.assertEquals(2, executor.executeBatchCalls);
        Assertions.assertEquals(1, executor.closeStatementsCalls);
        Mockito.verify(provider).reestablishConnection();
        Mockito.verify(provider, Mockito.never()).isConnectionValid();
    }

    @Test
    public void testFlushRetryShouldReconnectWhenBatchNextExceptionIsStatementClosed()
            throws Exception {
        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(connection);
        Mockito.when(provider.getConnection()).thenReturn(connection);
        Mockito.when(provider.reestablishConnection()).thenReturn(connection);

        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(
                        batchException(
                                "batch failed",
                                "HY000",
                                new SQLException("No operations allowed after statement closed.")));

        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));

        outputFormat.flush();

        Assertions.assertEquals(2, executor.prepareStatementsCalls);
        Assertions.assertEquals(2, executor.executeBatchCalls);
        Assertions.assertEquals(1, executor.closeStatementsCalls);
        Mockito.verify(provider).reestablishConnection();
        Mockito.verify(provider, Mockito.never()).isConnectionValid();
    }

    @Test
    public void testFlushRetryShouldReconnectWhenBindingFailsBecauseStatementHasBeenClosed()
            throws Exception {
        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(connection);
        Mockito.when(provider.getConnection()).thenReturn(connection);
        Mockito.when(provider.reestablishConnection()).thenReturn(connection);

        int[] prepareStatementsCalls = new int[1];
        int[] executeBatchCalls = new int[1];
        int[] closeStatementsCalls = new int[1];
        JdbcBatchStatementExecutor<SeaTunnelRow> executor =
                new JdbcBatchStatementExecutor<SeaTunnelRow>() {
                    @Override
                    public void prepareStatements(Connection ignored) {
                        prepareStatementsCalls[0]++;
                    }

                    @Override
                    public void addToBatch(SeaTunnelRow record) {}

                    @Override
                    public void executeBatch() {
                        executeBatchCalls[0]++;
                        if (executeBatchCalls[0] == 1) {
                            throw new JdbcConnectorException(
                                    JdbcConnectorErrorCode.DATA_TYPE_CAST_FAILED,
                                    "error field:id",
                                    new SQLException("This statement has been closed."));
                        }
                    }

                    @Override
                    public void closeStatements() {
                        closeStatementsCalls[0]++;
                    }
                };

        JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));

        outputFormat.flush();

        Assertions.assertEquals(2, prepareStatementsCalls[0]);
        Assertions.assertEquals(2, executeBatchCalls[0]);
        Assertions.assertEquals(1, closeStatementsCalls[0]);
        Mockito.verify(provider).reestablishConnection();
    }

    @Test
    public void testBufferedRowsAreReplayedOnceWhenSecondRowBindHitsClosedStatement()
            throws Exception {
        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(connection);
        Mockito.when(provider.getConnection()).thenReturn(connection);
        Mockito.when(provider.reestablishConnection()).thenReturn(connection);

        List<String> events = new ArrayList<>();
        List<List<Integer>> executedBatches = new ArrayList<>();
        List<Integer> currentBatch = new ArrayList<>();
        boolean[] failedOnce = new boolean[1];
        JdbcBatchStatementExecutor<SeaTunnelRow> delegate =
                new JdbcBatchStatementExecutor<SeaTunnelRow>() {
                    @Override
                    public void prepareStatements(Connection ignored) {
                        currentBatch.clear();
                    }

                    @Override
                    public void addToBatch(SeaTunnelRow record) {
                        int id = (Integer) record.getField(0);
                        events.add("bind:" + id);
                        if (!failedOnce[0] && id == 2) {
                            failedOnce[0] = true;
                            throw new JdbcConnectorException(
                                    JdbcConnectorErrorCode.DATA_TYPE_CAST_FAILED,
                                    "error field:id",
                                    new SQLException("This statement has been closed."));
                        }
                        currentBatch.add(id);
                    }

                    @Override
                    public void executeBatch() {
                        executedBatches.add(new ArrayList<>(currentBatch));
                        currentBatch.clear();
                    }

                    @Override
                    public void closeStatements() {
                        events.add("close");
                    }
                };
        BufferedBatchStatementExecutor buffered =
                new BufferedBatchStatementExecutor(delegate, Function.identity());

        JdbcOutputFormat<SeaTunnelRow, BufferedBatchStatementExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> buffered);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {1}));
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {2}));

        outputFormat.flush();

        Assertions.assertEquals(Collections.singletonList(Arrays.asList(1, 2)), executedBatches);
        Assertions.assertEquals(
                Arrays.asList("bind:1", "bind:2", "close", "bind:1", "bind:2"), events);
        Mockito.verify(provider).reestablishConnection();
    }

    @Test
    public void testFlushShouldNotReconnectWhenBindingFailsWithADataError() throws Exception {
        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(connection);
        Mockito.when(provider.getConnection()).thenReturn(connection);

        int[] executeBatchCalls = new int[1];
        JdbcBatchStatementExecutor<SeaTunnelRow> executor =
                new JdbcBatchStatementExecutor<SeaTunnelRow>() {
                    @Override
                    public void prepareStatements(Connection ignored) {}

                    @Override
                    public void addToBatch(SeaTunnelRow record) {}

                    @Override
                    public void executeBatch() {
                        executeBatchCalls[0]++;
                        throw new JdbcConnectorException(
                                JdbcConnectorErrorCode.DATA_TYPE_CAST_FAILED,
                                "error field:id",
                                new SQLException("invalid integer", "22003"));
                    }

                    @Override
                    public void closeStatements() {}
                };

        JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));

        JdbcConnectorException failure =
                Assertions.assertThrows(JdbcConnectorException.class, outputFormat::flush);

        Assertions.assertEquals("22003", ((SQLException) failure.getCause()).getSQLState());
        Assertions.assertEquals(1, executeBatchCalls[0]);
        Mockito.verify(provider, Mockito.never()).reestablishConnection();
    }

    @Test
    public void testFlushRetryShouldReconnectWhenSqlServerStatementHandleIsNotExecuting()
            throws Exception {
        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(connection);
        Mockito.when(provider.getConnection()).thenReturn(connection);
        Mockito.when(provider.reestablishConnection()).thenReturn(connection);

        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(
                        batchException(
                                "batch failed",
                                "HY000",
                                new SQLException("Statement handle is not executing.")));

        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));

        outputFormat.flush();

        Assertions.assertEquals(2, executor.prepareStatementsCalls);
        Assertions.assertEquals(2, executor.executeBatchCalls);
        Assertions.assertEquals(1, executor.closeStatementsCalls);
        Mockito.verify(provider).reestablishConnection();
        Mockito.verify(provider, Mockito.never()).isConnectionValid();
    }

    @Test
    public void testFlushShouldFailInsteadOfReconnectingWhenEarlierBatchIsUncommitted()
            throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(new SQLException("connection dropped", "08006"), 2);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();

        // The first batch is flushed into the open transaction; the writer commits it later.
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"BB"}));

        // Reconnecting would replay only "BB"; "AA" died with the old connection's transaction.
        Assertions.assertThrows(JdbcConnectorException.class, outputFormat::flush);
        Assertions.assertEquals(2, executor.executeBatchCalls);
        Mockito.verify(provider, Mockito.never()).reestablishConnection();
    }

    @Test
    public void testFlushShouldFailInsteadOfRetryingWhenTransactionIsRolledBack() throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Mockito.when(provider.isConnectionValid()).thenReturn(true);
        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(new SQLException("deadlock detected", "40001"), 2);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();

        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"BB"}));

        // A deadlock rolls back the whole transaction, including the earlier batch.
        Assertions.assertThrows(JdbcConnectorException.class, outputFormat::flush);
        Assertions.assertEquals(2, executor.executeBatchCalls);
        Mockito.verify(provider, Mockito.never()).reestablishConnection();
    }

    @Test
    public void testFlushRetryShouldReconnectAfterWriterEndedTransaction() throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(new SQLException("connection dropped", "08006"), 2);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();

        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();
        // The writer committed at the checkpoint, so nothing earlier is pending any more.
        outputFormat.markCommitted(provider.getConnection());
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"BB"}));

        outputFormat.flush();

        Assertions.assertEquals(3, executor.executeBatchCalls);
        Mockito.verify(provider).reestablishConnection();
    }

    @Test
    public void testFlushRetryShouldReconnectWithEarlierBatchOnAutoCommitConnection()
            throws Exception {
        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(connection.getAutoCommit()).thenReturn(true);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(connection);
        Mockito.when(provider.getConnection()).thenReturn(connection);
        Mockito.when(provider.reestablishConnection()).thenReturn(connection);
        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(new SQLException("connection dropped", "08006"), 2);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();

        // With auto-commit every earlier batch is already durable, so a reconnect loses nothing.
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"BB"}));
        outputFormat.flush();

        Assertions.assertEquals(3, executor.executeBatchCalls);
        Mockito.verify(provider).reestablishConnection();
    }

    @Test
    public void testCommitShouldFailWhenConnectionWithUncommittedBatchWasReplaced()
            throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Connection flushConnection = provider.getConnection();
        Connection replacement = Mockito.mock(Connection.class);
        TrackingJdbcBatchExecutor executor = new TrackingJdbcBatchExecutor(null, Integer.MAX_VALUE);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();

        // Reopening must preserve the batches already held by this connection.
        outputFormat.open();

        // A pooled provider swaps a dead connection for a new one; committing it would lose "AA".
        Assertions.assertThrows(
                JdbcConnectorException.class,
                () -> outputFormat.checkUncommittedBatchesOn(replacement));
        Assertions.assertDoesNotThrow(
                () -> outputFormat.checkUncommittedBatchesOn(flushConnection));

        // Rolling back the replacement does not bring "AA" back, so nothing may commit any more.
        outputFormat.markRolledBack(replacement, false);
        Assertions.assertThrows(
                JdbcConnectorException.class,
                () -> outputFormat.checkUncommittedBatchesOn(replacement));
        Assertions.assertThrows(
                JdbcConnectorException.class,
                () -> outputFormat.checkUncommittedBatchesOn(flushConnection));
    }

    @Test
    public void testCommitOfFlushConnectionClearsPendingBatches() throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Connection flushConnection = provider.getConnection();
        Connection replacement = Mockito.mock(Connection.class);
        TrackingJdbcBatchExecutor executor = new TrackingJdbcBatchExecutor(null, Integer.MAX_VALUE);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();

        // Committing a replacement is not a commit of "AA".
        outputFormat.markCommitted(replacement);
        Assertions.assertThrows(
                JdbcConnectorException.class,
                () -> outputFormat.checkUncommittedBatchesOn(replacement));

        // Committing the connection that held "AA" makes it durable; nothing is pending.
        outputFormat.markCommitted(flushConnection);
        Assertions.assertDoesNotThrow(() -> outputFormat.checkUncommittedBatchesOn(replacement));
    }

    @Test
    public void testFullRollbackOfOwnReportedBatchesDoesNotBlockLaterCommits() throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Connection connection = provider.getConnection();
        TrackingJdbcBatchExecutor executor = new TrackingJdbcBatchExecutor(null, Integer.MAX_VALUE);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();

        // Row-level error handling reports the rows it rolls back, so nothing is silently lost.
        outputFormat.markRolledBack(connection, true);
        Assertions.assertDoesNotThrow(() -> outputFormat.checkUncommittedBatchesOn(connection));
    }

    @Test
    public void testFullRollbackOfUnreportedBatchesBlocksLaterCommits() throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Connection connection = provider.getConnection();
        TrackingJdbcBatchExecutor executor = new TrackingJdbcBatchExecutor(null, Integer.MAX_VALUE);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();

        // A failed checkpoint rolled "AA" back without reporting it; a later commit on the same
        // connection must not report this interval as complete.
        outputFormat.markRolledBack(connection, false);
        outputFormat.open();
        JdbcConnectorException failure =
                Assertions.assertThrows(
                        JdbcConnectorException.class,
                        () -> outputFormat.checkUncommittedBatchesOn(connection));
        Assertions.assertTrue(
                failure.getMessage().contains("Flushed but uncommitted JDBC batches were lost"));
    }

    /** Rebuilding a format with the same provider must retain shared transaction loss. */
    @Test
    public void testRebuiltFormatKeepsSharedTransactionLoss() throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Connection connection = provider.getConnection();
        JdbcTransactionStateManager sharedStateManager =
                new JdbcTransactionStateManager("test queue");
        Mockito.when(provider.getTransactionStateManager())
                .thenReturn(Optional.of(sharedStateManager));
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> original =
                new JdbcOutputFormat<>(
                        provider,
                        buildConnectionConfig(),
                        () -> new TrackingJdbcBatchExecutor(null, Integer.MAX_VALUE));
        original.open();
        original.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        original.flush();
        original.markRolledBack(connection, false);

        // Schema changes construct a new format while retaining the provider and its shared state.
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> rebuilt =
                new JdbcOutputFormat<>(
                        provider,
                        buildConnectionConfig(),
                        () -> new TrackingJdbcBatchExecutor(null, Integer.MAX_VALUE));
        rebuilt.open();
        JdbcConnectorException failure =
                Assertions.assertThrows(
                        JdbcConnectorException.class,
                        () -> rebuilt.checkUncommittedBatchesOn(connection));
        Assertions.assertTrue(
                failure.getMessage().contains("Flushed but uncommitted JDBC batches were lost"));
    }

    @Test
    public void testLostConnectionBlocksCommitEvenWithoutRetries() throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Connection connection = provider.getConnection();
        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(new SQLException("connection dropped", "08006"), 2);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(
                        provider,
                        JdbcConnectionConfig.builder()
                                .url("jdbc:postgresql://localhost:5432/test")
                                .maxRetries(0)
                                .batchSize(1024)
                                .build(),
                        () -> executor);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"BB"}));

        Assertions.assertThrows(JdbcConnectorException.class, outputFormat::flush);
        // "AA" died with the connection; even the same connection object must not commit.
        Assertions.assertThrows(
                JdbcConnectorException.class,
                () -> outputFormat.checkUncommittedBatchesOn(connection));
    }

    @Test
    public void testCheckpointOwnedConflictFailsFastEvenWhenNothingIsPending() throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Mockito.when(provider.isConnectionValid()).thenReturn(true);
        Connection connection = provider.getConnection();
        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(new SQLException("deadlock detected", "40001"), 1);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();

        // Nothing was flushed into the transaction yet, but this flush does not own its commit
        // boundary (checkpoint-owned) and the executor cannot replay its records, so the local
        // retry is rejected: re-running executeBatch() would continue inside an already aborted
        // transaction. The conflict fails fast for checkpoint recovery instead.
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        Assertions.assertThrows(JdbcConnectorException.class, outputFormat::flush);

        Assertions.assertEquals(1, executor.executeBatchCalls);
        Mockito.verify(connection, Mockito.never()).rollback();
        // The failed batch was never recorded as flushed, so no shared uncommitted work is lost.
        Assertions.assertDoesNotThrow(
                () -> outputFormat.checkUncommittedBatchesOn(provider.getConnection()));
    }

    @Test
    public void testFlushOwnedConflictReplaysBatchWithReplayCapableExecutor() throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Mockito.when(provider.isConnectionValid()).thenReturn(true);
        Connection connection = provider.getConnection();
        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(
                        new SQLException("deadlock detected", "40001"), 1, true);
        NoSleepJdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new NoSleepJdbcOutputFormat<>(
                        provider, buildConnectionConfig(), () -> executor, true);
        outputFormat.open();

        // This flush owns its commit boundary and the executor retains its logical records while
        // clearing only the driver batch, so the conflict is rolled back and the whole flush is
        // replayed on the same executor.
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();

        Mockito.verify(connection, Mockito.times(1)).rollback();
        Assertions.assertEquals(1, executor.resetCalls);
        Assertions.assertEquals(2, executor.executeBatchCalls);
        Assertions.assertDoesNotThrow(
                () -> outputFormat.checkUncommittedBatchesOn(provider.getConnection()));
    }

    @Test
    public void testFlushShouldNotRetryRolledBackTransactionSharedWithOtherWriters()
            throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Mockito.when(provider.isConnectionValid()).thenReturn(true);
        // Another table on the same queue index already flushed into the shared transaction.
        JdbcTransactionStateManager sharedStateManager =
                new JdbcTransactionStateManager("test queue");
        sharedStateManager.recordFlush(new Object(), provider.getConnection());
        Mockito.when(provider.getTransactionStateManager())
                .thenReturn(Optional.of(sharedStateManager));
        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(new SQLException("deadlock detected", "40001"), 1);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();

        // The rollback discarded the other table's batch too, so this writer must not retry, and
        // no writer on the connection may commit.
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        Assertions.assertThrows(JdbcConnectorException.class, outputFormat::flush);
        Assertions.assertEquals(1, executor.executeBatchCalls);
        Assertions.assertTrue(sharedStateManager.isPoisoned());
        Assertions.assertThrows(
                JdbcConnectorException.class,
                () -> outputFormat.checkUncommittedBatchesOn(provider.getConnection()));
    }

    @Test
    public void testFlushShouldRetryRolledBackTransactionOnAutoCommitConnection() throws Exception {
        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(connection.getAutoCommit()).thenReturn(true);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(connection);
        Mockito.when(provider.getConnection()).thenReturn(connection);
        Mockito.when(provider.isConnectionValid()).thenReturn(true);
        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(new SQLException("deadlock detected", "40001"), 1);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.open();

        // With auto-commit only the failed batch was rolled back, so retrying it is safe.
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));
        outputFormat.flush();

        Assertions.assertEquals(2, executor.executeBatchCalls);
    }

    @ParameterizedTest
    @CsvSource({"false, 40001", "true, 40001", "false, 08006", "true, 08006"})
    public void testMixedDataAndTransactionFailureBlocksOtherWritersCommit(
            boolean rowErrorMode, String transactionFailureSqlState) throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Connection connection = provider.getConnection();
        Mockito.when(provider.isConnectionValid()).thenReturn(true);
        JdbcTransactionStateManager sharedStateManager =
                new JdbcTransactionStateManager("test queue");
        sharedStateManager.recordFlush(new Object(), connection);
        Mockito.when(provider.getTransactionStateManager())
                .thenReturn(Optional.of(sharedStateManager));
        TrackingJdbcBatchExecutor executor =
                new TrackingJdbcBatchExecutor(
                        batchException(
                                "batch contains a data error",
                                "23000",
                                new SQLException(
                                        "the shared transaction was lost",
                                        transactionFailureSqlState)));
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.setFailFastOnRowLevelSqlState(rowErrorMode);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));

        JdbcConnectorException flushFailure =
                Assertions.assertThrows(JdbcConnectorException.class, outputFormat::flush);
        Assertions.assertEquals(
                "batch contains a data error", flushFailure.getCause().getMessage());

        // A batch exception can also carry a data error. Neither data-error exit may hide that
        // another table's already flushed work was lost, even if the Connection object survives.
        Assertions.assertTrue(sharedStateManager.isPoisoned());
        JdbcConnectorException commitFailure =
                Assertions.assertThrows(
                        JdbcConnectorException.class,
                        () -> sharedStateManager.checkCommit(connection));
        Assertions.assertTrue(
                commitFailure
                        .getMessage()
                        .contains("Flushed but uncommitted JDBC batches were lost"));
        Assertions.assertTrue(
                commitFailure.getMessage().contains("lost connection or a transaction rollback"));
        Assertions.assertEquals(1, executor.executeBatchCalls);
        Mockito.verify(provider, Mockito.never()).reestablishConnection();
    }

    @ParameterizedTest
    @CsvSource({"false, 22001", "true, 22001", "false, 23000", "true, 23000"})
    public void testDataErrorDoesNotQueryTransactionMode(boolean rowErrorMode, String sqlState)
            throws Exception {
        JdbcConnectionProvider provider = manualCommitProvider();
        Connection connection = provider.getConnection();
        Mockito.when(provider.isConnectionValid()).thenReturn(true);
        SQLException dataError = new SQLException("invalid row", sqlState);
        TrackingJdbcBatchExecutor executor = new TrackingJdbcBatchExecutor(dataError);
        JdbcOutputFormat<SeaTunnelRow, TrackingJdbcBatchExecutor> outputFormat =
                new JdbcOutputFormat<>(provider, buildConnectionConfig(), () -> executor);
        outputFormat.setFailFastOnRowLevelSqlState(rowErrorMode);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));

        JdbcConnectorException failure =
                Assertions.assertThrows(JdbcConnectorException.class, outputFormat::flush);

        // Plain data errors need the normal rollback path, not a metadata call to classify a
        // transaction rollback. Keep the driver's original error and avoid that extra JDBC call.
        Assertions.assertSame(dataError, failure.getCause());
        Mockito.verify(connection, Mockito.never()).getAutoCommit();
        Assertions.assertEquals(1, executor.executeBatchCalls);
    }

    @Test
    public void testFlushRefreshesStatementsWithoutReestablishingWhenSharedConnectionReplaced()
            throws Exception {
        Connection oldConnection = Mockito.mock(Connection.class);
        Connection newConnection = Mockito.mock(Connection.class);
        Mockito.when(oldConnection.getAutoCommit()).thenReturn(true);
        Mockito.when(newConnection.getAutoCommit()).thenReturn(true);

        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(oldConnection);
        // Open sees oldConnection; after a sibling table replaces the shared connection,
        // flush sees newConnection and confirms it is valid.
        Mockito.when(provider.getConnection())
                .thenReturn(oldConnection, newConnection, newConnection);
        Mockito.when(provider.isConnectionValid()).thenReturn(true);

        List<Connection> preparedOn = new ArrayList<>();
        int[] closeCalls = new int[1];
        int[] executeCalls = new int[1];
        JdbcBatchStatementExecutor<SeaTunnelRow> executor =
                new JdbcBatchStatementExecutor<SeaTunnelRow>() {
                    private Connection boundConnection;

                    @Override
                    public void prepareStatements(Connection connection) {
                        boundConnection = connection;
                        preparedOn.add(connection);
                    }

                    @Override
                    public void addToBatch(SeaTunnelRow record) {}

                    @Override
                    public void executeBatch() throws SQLException {
                        executeCalls[0]++;
                        if (boundConnection == oldConnection) {
                            throw new SQLException("No operations allowed after statement closed.");
                        }
                    }

                    @Override
                    public void closeStatements() throws SQLException {
                        closeCalls[0]++;
                        throw new SQLException("Statement already closed");
                    }
                };

        JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> outputFormat =
                new NoSleepJdbcOutputFormat<>(
                        provider, buildConnectionConfig(), () -> executor, false);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));

        outputFormat.flush();

        Assertions.assertEquals(Arrays.asList(oldConnection, newConnection), preparedOn);
        Assertions.assertEquals(1, closeCalls[0]);
        Assertions.assertEquals(2, executeCalls[0]);
        Mockito.verify(provider, Mockito.never()).reestablishConnection();
    }

    @Test
    public void testFlushFallsBackToReestablishWhenReplacedSharedConnectionIsInvalid()
            throws Exception {
        Connection conn1 = Mockito.mock(Connection.class);
        Connection conn2 = Mockito.mock(Connection.class);
        Connection conn3 = Mockito.mock(Connection.class);
        Mockito.when(conn1.getAutoCommit()).thenReturn(true);
        Mockito.when(conn2.getAutoCommit()).thenReturn(true);
        Mockito.when(conn3.getAutoCommit()).thenReturn(true);

        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(conn1);
        Mockito.when(provider.getConnection()).thenReturn(conn1, conn2);
        Mockito.when(provider.isConnectionValid()).thenReturn(false);
        Mockito.when(provider.reestablishConnection()).thenReturn(conn3);

        List<Connection> preparedOn = new ArrayList<>();
        JdbcBatchStatementExecutor<SeaTunnelRow> executor =
                new JdbcBatchStatementExecutor<SeaTunnelRow>() {
                    private Connection boundConnection;

                    @Override
                    public void prepareStatements(Connection connection) {
                        boundConnection = connection;
                        preparedOn.add(connection);
                    }

                    @Override
                    public void addToBatch(SeaTunnelRow record) {}

                    @Override
                    public void executeBatch() throws SQLException {
                        if (boundConnection != conn3) {
                            throw new SQLException("No operations allowed after statement closed.");
                        }
                    }

                    @Override
                    public void closeStatements() {}
                };

        JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> outputFormat =
                new NoSleepJdbcOutputFormat<>(
                        provider, buildConnectionConfig(), () -> executor, false);
        outputFormat.open();
        outputFormat.writeRecord(new SeaTunnelRow(new Object[] {"AA"}));

        outputFormat.flush();

        Assertions.assertEquals(Arrays.asList(conn1, conn3), preparedOn);
        Mockito.verify(provider, Mockito.times(1)).reestablishConnection();
    }

    @Test
    public void testTwoTablesSharingPooledConnectionReconnectOnlyOnceOnDisconnect()
            throws Exception {
        Connection conn1 = Mockito.mock(Connection.class);
        Connection conn2 = Mockito.mock(Connection.class);
        Mockito.when(conn1.getAutoCommit()).thenReturn(true);
        Mockito.when(conn2.getAutoCommit()).thenReturn(true);

        // Minimal shared-pool provider modelling two tables sharing one connection per queue index.
        Connection[] active = new Connection[] {conn1};
        boolean[] activeValid = new boolean[] {true};
        int[] reestablishCount = new int[1];
        JdbcConnectionProvider sharedProvider =
                new JdbcConnectionProvider() {
                    @Override
                    public Connection getConnection() {
                        return active[0];
                    }

                    @Override
                    public boolean isConnectionValid() {
                        return activeValid[0];
                    }

                    @Override
                    public Connection getOrEstablishConnection() {
                        return active[0];
                    }

                    @Override
                    public void closeConnection() {}

                    @Override
                    public Connection reestablishConnection() {
                        reestablishCount[0]++;
                        active[0] = conn2;
                        activeValid[0] = true;
                        return active[0];
                    }
                };

        JdbcOutputFormat.StatementExecutorFactory<JdbcBatchStatementExecutor<SeaTunnelRow>>
                executorFactory =
                        () ->
                                new JdbcBatchStatementExecutor<SeaTunnelRow>() {
                                    private Connection bound;

                                    @Override
                                    public void prepareStatements(Connection connection) {
                                        bound = connection;
                                    }

                                    @Override
                                    public void addToBatch(SeaTunnelRow record) {}

                                    @Override
                                    public void executeBatch() throws SQLException {
                                        if (bound != active[0] || !activeValid[0]) {
                                            throw new SQLException(
                                                    "No operations allowed after statement"
                                                            + " closed.");
                                        }
                                    }

                                    @Override
                                    public void closeStatements() {}
                                };

        JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> tableA =
                new NoSleepJdbcOutputFormat<>(
                        sharedProvider, buildConnectionConfig(), executorFactory, false);
        JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> tableB =
                new NoSleepJdbcOutputFormat<>(
                        sharedProvider, buildConnectionConfig(), executorFactory, false);
        tableA.open();
        tableB.open();

        // Simulate the shared connection dropping.
        activeValid[0] = false;

        // Table A triggers the single reconnect from conn1 -> conn2.
        tableA.writeRecord(new SeaTunnelRow(new Object[] {"A1"}));
        tableA.flush();
        Assertions.assertEquals(1, reestablishCount[0]);
        Assertions.assertSame(conn2, active[0]);

        // Table B hits closed statement on conn1, sees active == conn2 is healthy, and only
        // refreshes its own statements without tearing down conn2.
        tableB.writeRecord(new SeaTunnelRow(new Object[] {"B1"}));
        tableB.flush();
        Assertions.assertEquals(1, reestablishCount[0]);
        Assertions.assertSame(conn2, active[0]);

        // Table A continues writing on conn2 with zero cascading errors.
        tableA.writeRecord(new SeaTunnelRow(new Object[] {"A2"}));
        tableA.flush();
        Assertions.assertEquals(1, reestablishCount[0]);
    }

    private static JdbcConnectionProvider manualCommitProvider() throws Exception {
        JdbcConnectionProvider provider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(connection.getAutoCommit()).thenReturn(false);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(connection);
        Mockito.when(provider.getConnection()).thenReturn(connection);
        Mockito.when(provider.reestablishConnection()).thenReturn(connection);
        return provider;
    }

    private JdbcConnectionConfig buildConnectionConfig() {
        return JdbcConnectionConfig.builder()
                .url("jdbc:postgresql://localhost:5432/test")
                .maxRetries(1)
                .batchSize(1024)
                .build();
    }

    private static BatchUpdateException batchException(
            String message, String sqlState, SQLException nextException) {
        BatchUpdateException exception = new BatchUpdateException(message, sqlState, new int[0]);
        exception.setNextException(nextException);
        return exception;
    }

    private static class TrackingJdbcBatchExecutor
            implements JdbcBatchStatementExecutor<SeaTunnelRow> {
        private final SQLException firstFailure;
        private final int failOnCall;
        private final boolean replayCapable;
        private boolean failedOnce;
        private int prepareStatementsCalls;
        private int executeBatchCalls;
        private int closeStatementsCalls;
        private int resetCalls;

        private TrackingJdbcBatchExecutor(SQLException firstFailure) {
            this(firstFailure, 1);
        }

        private TrackingJdbcBatchExecutor(SQLException firstFailure, int failOnCall) {
            this(firstFailure, failOnCall, false);
        }

        private TrackingJdbcBatchExecutor(
                SQLException firstFailure, int failOnCall, boolean replayCapable) {
            this.firstFailure = firstFailure;
            this.failOnCall = failOnCall;
            this.replayCapable = replayCapable;
        }

        @Override
        public void prepareStatements(Connection connection) {
            prepareStatementsCalls++;
        }

        @Override
        public void addToBatch(SeaTunnelRow record) {}

        @Override
        public void executeBatch() throws SQLException {
            executeBatchCalls++;
            if (!failedOnce && executeBatchCalls >= failOnCall) {
                failedOnce = true;
                throw firstFailure;
            }
        }

        @Override
        public boolean supportsTransactionConflictRetry() {
            return replayCapable;
        }

        @Override
        public void resetForTransactionConflictRetry() {
            resetCalls++;
        }

        @Override
        public void closeStatements() {
            closeStatementsCalls++;
        }
    }

    /** A format without retry backoff sleep, so conflict-retry tests stay fast. */
    private static class NoSleepJdbcOutputFormat<I, E extends JdbcBatchStatementExecutor<I>>
            extends JdbcOutputFormat<I, E> {
        private NoSleepJdbcOutputFormat(
                JdbcConnectionProvider connectionProvider,
                JdbcConnectionConfig jdbcConnectionConfig,
                StatementExecutorFactory<E> statementExecutorFactory,
                boolean commitOnFlush) {
            super(
                    connectionProvider,
                    jdbcConnectionConfig,
                    statementExecutorFactory,
                    commitOnFlush);
        }

        @Override
        protected void sleepBeforeFlushRetry(long sleepMs) throws InterruptedException {}
    }
}
