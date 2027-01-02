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

import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcTransactionStateManager;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.JdbcBatchStatementExecutor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkNotNull;

/** A JDBC outputFormat */
public class JdbcOutputFormat<I, E extends JdbcBatchStatementExecutor<I>> implements Serializable {

    protected final JdbcConnectionProvider connectionProvider;

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(JdbcOutputFormat.class);

    private final JdbcConnectionConfig jdbcConnectionConfig;
    private final StatementExecutorFactory<E> statementExecutorFactory;
    private final boolean commitOnFlush;
    // Target table used only to add database/table context to flush failures. Null when the
    // builder cannot resolve it, in which case the messages stay unchanged.
    @Nullable private final String tableIdentifier;

    private transient E jdbcStatementExecutor;
    private transient int batchCount = 0;
    private transient volatile boolean closed = false;
    private transient volatile boolean flushFailed = false;
    private transient volatile boolean commitFailed = false;
    private transient volatile Exception flushException;
    // The connection the statement executor was prepared on.
    private transient Connection executorConnection;
    // Resolved once in open(), shared across writers on the same pooled connection when available.
    // The provider is the owner key, because schema changes rebuild this format with the same
    // provider.
    private transient volatile JdbcTransactionStateManager transactionStateManager;
    private transient long lastFlushTimeMs;
    private transient boolean failFastOnRowLevelSqlState;

    public JdbcOutputFormat(
            JdbcConnectionProvider connectionProvider,
            JdbcConnectionConfig jdbcConnectionConfig,
            StatementExecutorFactory<E> statementExecutorFactory) {
        this(connectionProvider, jdbcConnectionConfig, statementExecutorFactory, false, null);
    }

    public JdbcOutputFormat(
            JdbcConnectionProvider connectionProvider,
            JdbcConnectionConfig jdbcConnectionConfig,
            StatementExecutorFactory<E> statementExecutorFactory,
            boolean commitOnFlush) {
        this(
                connectionProvider,
                jdbcConnectionConfig,
                statementExecutorFactory,
                commitOnFlush,
                null);
    }

    /**
     * Creates an output format with an optional target-table label.
     *
     * <p>The label is diagnostic only: it is appended to flush and commit failure messages so a
     * multi-table job can identify the failing {@code database.table}. It does not affect the
     * generated SQL or route records to another table. Passing {@code null} (as the compatibility
     * constructors do) keeps the previous messages unchanged.
     *
     * @param tableIdentifier {@code database.table} label for failure messages, or {@code null}
     */
    public JdbcOutputFormat(
            JdbcConnectionProvider connectionProvider,
            JdbcConnectionConfig jdbcConnectionConfig,
            StatementExecutorFactory<E> statementExecutorFactory,
            boolean commitOnFlush,
            @Nullable String tableIdentifier) {
        this.connectionProvider = checkNotNull(connectionProvider);
        this.jdbcConnectionConfig = checkNotNull(jdbcConnectionConfig);
        this.statementExecutorFactory = checkNotNull(statementExecutorFactory);
        this.commitOnFlush = commitOnFlush;
        this.tableIdentifier = tableIdentifier;
    }

    /** Adds the target table to a failure message when it is known. */
    private String tableSuffix() {
        return tableIdentifier == null ? "" : " for table " + tableIdentifier;
    }

    /**
     * Builds the exception for a batch failure. With a known target the message names the table;
     * without one, the cause-only constructor preserves the legacy message exactly.
     */
    private JdbcConnectorException batchFlushFailed(SQLException cause) {
        if (tableIdentifier == null) {
            return new JdbcConnectorException(CommonErrorCodeDeprecated.FLUSH_DATA_FAILED, cause);
        }
        return new JdbcConnectorException(
                CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                "JDBC batch flush failed" + tableSuffix() + ".",
                cause);
    }

    /** Opens the connection and initializes statements and the transaction state. */
    public void open() throws IOException {
        try {
            connectionProvider.getOrEstablishConnection();
        } catch (Exception e) {
            throw new JdbcConnectorException(
                    JdbcConnectorErrorCode.CONNECT_DATABASE_FAILED,
                    "unable to open JDBC writer",
                    e);
        }
        if (transactionStateManager == null) {
            transactionStateManager =
                    connectionProvider
                            .getTransactionStateManager()
                            .orElseGet(JdbcTransactionStateManager::new);
        }
        jdbcStatementExecutor = createAndOpenStatementExecutor(statementExecutorFactory);
        lastFlushTimeMs = System.currentTimeMillis();
    }

    private E createAndOpenStatementExecutor(StatementExecutorFactory<E> statementExecutorFactory) {
        E exec = statementExecutorFactory.get();
        try {
            Connection connection = connectionProvider.getConnection();
            exec.prepareStatements(connection);
            executorConnection = connection;
        } catch (SQLException e) {
            throw new JdbcConnectorException(
                    CommonErrorCodeDeprecated.SQL_OPERATION_FAILED,
                    "unable to open JDBC writer",
                    e);
        }
        return exec;
    }

    public void checkFlushException() {
        if (flushException != null) {
            throw new JdbcConnectorException(
                    CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                    "Writing records to JDBC failed" + tableSuffix() + ".",
                    flushException);
        }
    }

    public final synchronized void writeRecord(I record) {
        writeRecordWithAutoFlush(record);
    }

    public final synchronized boolean writeRecordWithAutoFlush(I record) {
        checkFlushException();
        try {
            addToBatch(record);
            batchCount++;
            if (batchCount > 0 && (isOverMaxBatchSizeLimit() || isOverMaxBatchIntervalLimit())) {
                flush();
                return true;
            }
            return false;
        } catch (Exception e) {
            throw new JdbcConnectorException(
                    CommonErrorCodeDeprecated.SQL_OPERATION_FAILED,
                    "Writing records to JDBC failed" + tableSuffix() + ".",
                    e);
        }
    }

    protected void addToBatch(I record) throws SQLException {
        jdbcStatementExecutor.addToBatch(record);
    }

    /**
     * Clears pending batched statements without executing them. Used for row-level error handling
     * to discard failed batches.
     */
    public synchronized void clearBatchSilently() {
        try {
            jdbcStatementExecutor.clearBatch();
            batchCount = 0;
        } catch (SQLException e) {
            throw new JdbcConnectorException(
                    CommonErrorCodeDeprecated.SQL_OPERATION_FAILED,
                    "Failed to clear JDBC batch after row-level error" + tableSuffix() + ".",
                    e);
        }
    }

    /**
     * Clears the failure latch only after a failed row batch has been discarded and rolled back.
     */
    public synchronized void resetAfterRowError() {
        if (failFastOnRowLevelSqlState && batchCount == 0 && !commitFailed) {
            flushFailed = false;
            flushException = null;
        }
    }

    public boolean hasCommitFailed() {
        return commitFailed;
    }

    /**
     * Records a non-XA writer's commit failure before any rollback or local retry. The database may
     * have rolled back the whole transaction, so neither this writer nor another writer with
     * pending work on the same transaction may acknowledge it by committing again.
     *
     * @param failure the original commit exception, retained for subsequent failure reporting
     */
    public synchronized void markCommitFailed(Exception failure) {
        commitFailed = true;
        recordFlushException(failure);
        transactionStateManager.markPendingWorkLost(
                "a JDBC commit failed and the transaction outcome is unknown");
    }

    public synchronized void setFailFastOnRowLevelSqlState(boolean failFastOnRowLevelSqlState) {
        this.failFastOnRowLevelSqlState = failFastOnRowLevelSqlState;
    }

    public synchronized void flush() throws IOException {
        if (flushException != null) {
            LOG.warn(
                    String.format(
                            "An exception occurred during the previous flush process %s, skipping"
                                    + " this flush",
                            ExceptionUtils.getMessage(flushException)));
            return;
        }

        if (batchCount == 0) {
            LOG.debug("No data to flush.");
            return;
        }

        final int sleepMs = 1000;
        for (int i = 0; i <= jdbcConnectionConfig.getMaxRetries(); i++) {
            try {
                attemptFlush();
                commitAfterFlushIfNeeded();
                trackUncommittedBatchIfNeeded();
                batchCount = 0;
                flushFailed = false;
                flushException = null;
                lastFlushTimeMs = System.currentTimeMillis();
                break;
            } catch (SQLException e) {
                recordFlushException(e);
                LOG.error("JDBC executeBatch error, retry times = {}", i, e);
                List<SQLException> sqlExceptions = findSqlExceptions(e);
                if (isTransactionRolledBack(sqlExceptions) || isConnectionLost(sqlExceptions)) {
                    // A batch exception may contain both data errors and a transaction failure.
                    // Record lost shared work before either data-error path returns, so other
                    // writers cannot commit even if row-error handling discards this batch.
                    transactionStateManager.markPendingWorkLost(
                            "a flush failed with a lost connection or a transaction rollback");
                }
                // Row-error mode delegates failed data batches to the writer for rollback.
                if (failFastOnRowLevelSqlState && isRowLevelSqlState(e)) {
                    throw batchFlushFailed(e);
                }

                boolean retryableTransactionConflict =
                        isRetryableTransactionConflict(sqlExceptions);
                boolean transactionConflict = false;
                if (retryableTransactionConflict) {
                    // An auto-commit connection keeps every statement in its own transaction, so
                    // the failed attempt replayed nothing and the legacy generic retry below is
                    // safe. Fail fast only when the flush does not own the transaction boundary
                    // (checkpoint / XA) or the executor cannot retain its records for replay.
                    boolean canRetry;
                    try {
                        canRetry = canRetryTransactionConflict();
                        if (!canRetry && !isAutoCommitConnection()) {
                            throw new JdbcConnectorException(
                                    CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                                    "JDBC transaction conflict cannot be retried inside the current"
                                            + " transaction boundary.",
                                    e);
                        }
                    } catch (SQLException transactionStateException) {
                        throw new JdbcConnectorException(
                                CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                                "Unable to inspect JDBC transaction state after a transaction conflict.",
                                transactionStateException);
                    }
                    if (canRetry) {
                        transactionConflict = true;
                        try {
                            rollbackAfterTransactionConflict();
                        } catch (SQLException rollbackException) {
                            throw new JdbcConnectorException(
                                    CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                                    "Unable to rollback JDBC transaction after a transaction conflict.",
                                    rollbackException);
                        }
                    }
                }
                SQLException nonRetryableDataException =
                        findNonRetryableDataException(sqlExceptions);
                if (nonRetryableDataException != null) {
                    boolean connectionValid;
                    try {
                        connectionValid = connectionProvider.isConnectionValid();
                    } catch (SQLException exception) {
                        LOG.error("JDBC connection validity check failed.", exception);
                        throw new JdbcConnectorException(
                                JdbcConnectorErrorCode.CONNECT_DATABASE_FAILED,
                                "JDBC connection validity check failed",
                                exception);
                    }
                    if (connectionValid) {
                        LOG.error(
                                "Flush failed by non-retryable data error. batchCount={}, retry"
                                        + " times = {}, sqlState={}, errorCode={}",
                                batchCount,
                                i,
                                nonRetryableDataException.getSQLState(),
                                nonRetryableDataException.getErrorCode(),
                                e);
                        throw batchFlushFailed(e);
                    }
                }

                if (i >= jdbcConnectionConfig.getMaxRetries()) {
                    throw batchFlushFailed(e);
                }
                if (transactionStateManager.hasPendingOrLostWork()) {
                    // A retry would re-send only the current batch. Earlier batches live only in
                    // the open transaction, which a reconnect discards and a deadlock or abort can
                    // already have rolled back, so retrying could commit a partial result. The
                    // state is shared by the writers of a multi-table sink that use the same
                    // connection, so this also covers batches flushed by another table. When
                    // nothing is pending, a class-40 rollback discarded only the failed batch,
                    // so re-sending it is safe.
                    throw new JdbcConnectorException(
                            CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                            "JDBC flush failed"
                                    + tableSuffix()
                                    + " while the open transaction may hold earlier"
                                    + " flushed, uncommitted batches. Not retrying only the"
                                    + " current batch, because those batches may already be"
                                    + " rolled back. The job will recover from the last"
                                    + " checkpoint.",
                            e);
                }
                try {
                    // A transaction-conflict retry must keep the executor: its buffer still
                    // holds the records the next attempt replays after the rollback.
                    if (!transactionConflict && shouldRefreshExecutor(sqlExceptions)) {
                        Connection replacedConnection = findHealthyReplacementConnection();
                        if (replacedConnection != null) {
                            LOG.warn(
                                    "Shared JDBC connection was already replaced{}; refreshing"
                                            + " statements on the current healthy connection"
                                            + " instead of reestablishing it.",
                                    tableSuffix());
                            refreshExecutorOnCurrentConnection(replacedConnection);
                        } else {
                            updateExecutor(true);
                        }
                    }
                } catch (Exception exception) {
                    LOG.error(
                            "JDBC connection is not valid, and reestablish connection failed.",
                            exception);
                    throw new JdbcConnectorException(
                            JdbcConnectorErrorCode.CONNECT_DATABASE_FAILED,
                            "Reestablish JDBC connection failed",
                            exception);
                }
                try {
                    long retrySleepMs = (long) sleepMs * i;
                    if (retryableTransactionConflict) {
                        retrySleepMs =
                                (long) sleepMs * (i + 1)
                                        + ThreadLocalRandom.current().nextLong(sleepMs);
                    }
                    sleepBeforeFlushRetry(retrySleepMs);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new JdbcConnectorException(
                            CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                            "unable to flush"
                                    + tableSuffix()
                                    + "; interrupted while doing another attempt",
                            e);
                }
            }
        }
    }

    protected void attemptFlush() throws SQLException {
        try {
            jdbcStatementExecutor.executeBatch();
        } catch (JdbcConnectorException exception) {
            // Row binding wraps a closed statement as a connector exception. Flush retry
            // only catches SQLException, so surface the original connection failure.
            SQLException connectionFailure = closedConnectionFailure(exception);
            if (connectionFailure == null) {
                throw exception;
            }
            throw connectionFailure;
        }
    }

    /**
     * Returns the outermost SQLException when the chain contains a lost connection or a closed
     * statement. The whole chain is scanned so a connection failure buried under a conversion
     * wrapper still retries, but the returned exception keeps its next-exception chain. A chain
     * that only contains a data error returns null and flush stays fail-fast.
     */
    private SQLException closedConnectionFailure(Throwable failure) {
        List<SQLException> sqlExceptions = findSqlExceptions(failure);
        if (sqlExceptions.isEmpty() || !isConnectionLost(sqlExceptions)) {
            return null;
        }
        return sqlExceptions.get(0);
    }

    /**
     * Commits the transaction after a successful batch flush when the connection uses manual
     * commit.
     *
     * <p>This is only enabled for the non-XA writer when checkpointing is disabled, so each
     * batch-size / batch-interval triggered flush carries its own commit boundary instead of
     * accumulating every flushed batch in one unbounded transaction until close. When checkpointing
     * is enabled the commit boundary stays at prepareCommit, keeping the existing checkpoint
     * semantics unchanged.
     */
    private void commitAfterFlushIfNeeded() throws SQLException {
        if (!commitOnFlush) {
            return;
        }
        Connection connection = connectionProvider.getConnection();
        if (connection != null && !connection.getAutoCommit()) {
            try {
                connection.commit();
            } catch (SQLException e) {
                commitFailed = true;
                recordFlushException(e);
                throw new JdbcConnectorException(
                        CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                        "JDBC commit after flush failed"
                                + tableSuffix()
                                + ". The batch commit result is unknown, so"
                                + " the writer will not retry this batch silently.",
                        e);
            }
        }
    }

    /**
     * Remembers the connection that holds a successfully flushed but uncommitted batch.
     *
     * <p>Applies when the writer commits at checkpoint time (or on a timer flush) on a
     * manual-commit connection: every batch flushed before that commit exists only in the open
     * transaction of this connection. Reads the executor's own connection, so no pool validation
     * runs per flush.
     */
    private void trackUncommittedBatchIfNeeded() {
        if (isManualCommitTransaction()) {
            transactionStateManager.recordFlush(connectionProvider, executorConnection);
        }
    }

    /** Whether the failure means the connection, and with it the open transaction, is gone. */
    private boolean isConnectionLost(List<SQLException> sqlExceptions) {
        return hasConnectionErrorSqlState(sqlExceptions) || isStatementClosed(sqlExceptions);
    }

    /** Whether flushed batches stay in an open transaction until the writer commits. */
    private boolean isManualCommitTransaction() {
        if (commitOnFlush || executorConnection == null) {
            return false;
        }
        try {
            return !executorConnection.getAutoCommit();
        } catch (SQLException e) {
            // Assume manual commit so that losing this transaction cannot pass unnoticed.
            LOG.warn("Unable to read JDBC auto-commit mode.", e);
            return true;
        }
    }

    /**
     * SQLState class 40 (transaction rollback, for example a deadlock) may have rolled back the
     * whole open transaction. Earlier batches cannot be assumed to have survived the failure.
     */
    private boolean isTransactionRolledBack(List<SQLException> sqlExceptions) {
        for (SQLException sqlException : sqlExceptions) {
            String sqlState = sqlException.getSQLState();
            if (sqlState != null && sqlState.startsWith("40")) {
                return isManualCommitTransaction();
            }
        }
        return false;
    }

    /**
     * Called by the writer after it committed {@code connection} successfully. Clears the pending
     * work for every writer that shares the connection, because the commit covered all of them.
     *
     * <p>Part of the manual-commit protocol driven by {@code JdbcSinkWriter}. Other writers, for
     * example the XA writer, must not call it.
     *
     * @param connection the connection the writer committed
     */
    public void markCommitted(Connection connection) {
        transactionStateManager.markCommitted(connection);
    }

    /**
     * Called by the writer after it rolled back the whole transaction of {@code connection}. If the
     * rollback discarded flushed work that nobody reports, no writer on that connection may commit
     * in this checkpoint interval any more.
     *
     * <p>Part of the manual-commit protocol driven by {@code JdbcSinkWriter}. Other writers, for
     * example the XA writer, must not call it.
     *
     * @param connection the connection the writer rolled back
     * @param ownWorkReported whether the writer reports its own discarded rows (row-level error
     *     handling does); otherwise discarding them also poisons the interval
     */
    public void markRolledBack(Connection connection, boolean ownWorkReported) {
        transactionStateManager.markRolledBack(connectionProvider, connection, ownWorkReported);
    }

    /**
     * Replaces the savepoint boundary of row-level error handling with a new savepoint at the
     * current end of the transaction of {@code connection}. The boundary is shared by every writer
     * on the connection, so no writer keeps a savepoint that another writer's release, rollback or
     * commit destroyed.
     *
     * <p>Part of the manual-commit protocol driven by {@code JdbcSinkWriter}. Other writers, for
     * example the XA writer, must not call it.
     *
     * @param connection the connection whose transaction gets the new boundary
     * @throws SQLException if the savepoint cannot be set
     */
    public void moveSavepointBoundary(Connection connection) throws SQLException {
        transactionStateManager.moveBoundary(connection);
    }

    /**
     * Rolls {@code connection} back to the savepoint boundary, if it has one. Work flushed before
     * the boundary stays pending; if another writer flushed after it, no writer on the connection
     * may commit in this checkpoint interval any more.
     *
     * <p>Part of the manual-commit protocol driven by {@code JdbcSinkWriter}. Other writers, for
     * example the XA writer, must not call it.
     *
     * @param connection the connection to roll back
     * @return false when there is no boundary and nothing was rolled back
     * @throws SQLException if the rollback fails
     */
    public boolean rollbackToSavepointBoundary(Connection connection) throws SQLException {
        return transactionStateManager.rollbackToBoundary(connectionProvider, connection);
    }

    /**
     * Fails if committing {@code commitConnection} could lose flushed work: either the connection
     * that held the flushed batches was replaced (a pooled provider swaps a dead cached connection
     * on {@code getConnection()}, and committing the replacement would succeed while the batches on
     * the lost connection were rolled back with it), or flushed work of this checkpoint interval
     * was already lost, possibly by another writer on the same connection.
     *
     * <p>Part of the manual-commit protocol driven by {@code JdbcSinkWriter}. Other writers, for
     * example the XA writer, must not call it.
     *
     * @param commitConnection the connection the writer is about to commit
     */
    public void checkUncommittedBatchesOn(Connection commitConnection) {
        if (commitFailed) {
            checkFlushException();
        }
        transactionStateManager.checkCommit(commitConnection);
    }

    /**
     * Whether flushed but uncommitted work on this writer's transaction was lost in this checkpoint
     * interval, so that no writer on the transaction may commit any more.
     *
     * <p>Part of the manual-commit protocol driven by {@code JdbcSinkWriter}. Other writers, for
     * example the XA writer, must not call it.
     *
     * @return whether a commit of the transaction would be refused
     */
    public boolean isPendingWorkLost() {
        return transactionStateManager != null && transactionStateManager.isPoisoned();
    }

    private boolean isRowLevelSqlState(SQLException sqlException) {
        Set<SQLException> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        SQLException current = sqlException;
        while (current != null && visited.add(current)) {
            String sqlState = current.getSQLState();
            if (sqlState != null && (sqlState.startsWith("22") || sqlState.startsWith("23"))) {
                return true;
            }
            current = current.getNextException();
        }
        return false;
    }

    /** Executes prepared statement and closes all resources of this instance. */
    public synchronized void close() {
        if (!closed) {
            closed = true;
            flushBufferedRecords();
            closeStatements();
        }
        connectionProvider.closeConnection();
        checkFlushException();
    }

    private void flushBufferedRecords() {
        if (batchCount > 0 && !flushFailed) {
            try {
                flush();
            } catch (Exception e) {
                LOG.warn("Writing records to JDBC failed.", e);
                flushFailed = true;
                flushException =
                        new JdbcConnectorException(
                                CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                                "Writing records to JDBC failed" + tableSuffix() + ".",
                                e);
            }
        } else if (batchCount > 0) {
            LOG.warn(
                    "Skip flushing buffered JDBC records during close because the previous flush"
                            + " failed.");
        }
    }

    public void closeStatements() {
        try {
            if (jdbcStatementExecutor != null) {
                jdbcStatementExecutor.closeStatements();
            }
        } catch (SQLException | JdbcConnectorException e) {
            LOG.warn("Close JDBC writer failed.", e);
        }
    }

    private boolean isOverMaxBatchSizeLimit() {
        return jdbcConnectionConfig.getBatchSize() > 0
                && batchCount >= jdbcConnectionConfig.getBatchSize();
    }

    private boolean isOverMaxBatchIntervalLimit() {
        long batchIntervalMs = jdbcConnectionConfig.getBatchIntervalMs();
        return batchIntervalMs > 0
                && (System.currentTimeMillis() - lastFlushTimeMs) >= batchIntervalMs;
    }

    private void recordFlushException(Exception e) {
        flushFailed = true;
        flushException =
                e instanceof JdbcConnectorException
                        ? e
                        : new JdbcConnectorException(
                                CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                                "Writing records to JDBC failed" + tableSuffix() + ".",
                                e);
    }

    protected void sleepBeforeFlushRetry(long sleepMs) throws InterruptedException {
        Thread.sleep(sleepMs);
    }

    private List<SQLException> findSqlExceptions(Throwable throwable) {
        List<SQLException> sqlExceptions = new ArrayList<>();
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof SQLException) {
                collectSqlExceptionChain((SQLException) current, sqlExceptions);
            }
            current = current.getCause();
        }
        return sqlExceptions;
    }

    private void collectSqlExceptionChain(
            SQLException sqlException, List<SQLException> sqlExceptions) {
        SQLException current = sqlException;
        while (current != null) {
            sqlExceptions.add(current);
            current = current.getNextException();
        }
    }

    private SQLException findNonRetryableDataException(List<SQLException> sqlExceptions) {
        for (SQLException sqlException : sqlExceptions) {
            if (isNonRetryableDataException(sqlException)) {
                return sqlException;
            }
        }
        return null;
    }

    private boolean isNonRetryableDataException(SQLException sqlException) {
        if (sqlException instanceof SQLDataException
                || sqlException instanceof SQLIntegrityConstraintViolationException) {
            return true;
        }

        String sqlState = sqlException.getSQLState();
        if (sqlState != null && (sqlState.startsWith("22") || sqlState.startsWith("23"))) {
            return true;
        }

        return isOracleDataException(sqlException);
    }

    /**
     * Returns whether the current transaction is owned by this flush and can be replayed safely.
     * Checkpoint and XA transactions span multiple flushes, so their conflicts must be propagated
     * to the owner that can replay the complete transaction.
     */
    private boolean canRetryTransactionConflict() throws SQLException {
        if (!commitOnFlush) {
            return false;
        }
        if (jdbcStatementExecutor == null
                || !jdbcStatementExecutor.supportsTransactionConflictRetry()) {
            return false;
        }
        Connection connection = connectionProvider.getConnection();
        return connection != null && !connection.getAutoCommit();
    }

    /** Returns whether the current connection keeps each JDBC statement in its own transaction. */
    private boolean isAutoCommitConnection() throws SQLException {
        Connection connection = connectionProvider.getConnection();
        return connection != null && connection.getAutoCommit();
    }

    /**
     * Rolls back the failed flush transaction and clears only the driver's partial batch. The
     * executor retains its logical records so a following flush attempt can replay them.
     */
    private void rollbackAfterTransactionConflict() throws SQLException {
        Connection connection = connectionProvider.getConnection();
        if (connection != null && !connection.getAutoCommit()) {
            connection.rollback();
        }
        // Clear the driver's partially submitted batch while retaining the logical records.
        jdbcStatementExecutor.resetForTransactionConflictRetry();
    }

    /**
     * Identifies database transaction conflicts using PostgreSQL SQLSTATEs 40P01/40001 and Oracle
     * vendor code 60 with the ORA-00060 message.
     */
    private boolean isRetryableTransactionConflict(List<SQLException> sqlExceptions) {
        for (SQLException sqlException : sqlExceptions) {
            String sqlState = sqlException.getSQLState();
            int vendorCode = sqlException.getErrorCode();
            if ("40P01".equals(sqlState) || "40001".equals(sqlState)) {
                return true;
            }
            String message = sqlException.getMessage();
            if (vendorCode == 60
                    && message != null
                    && message.toUpperCase(Locale.ROOT).contains("ORA-00060")) {
                return true;
            }
        }
        return false;
    }

    private boolean isOracleDataException(SQLException sqlException) {
        String message = sqlException.getMessage();
        if (message == null) {
            return false;
        }

        String normalizedMessage = message.toUpperCase(Locale.ROOT);
        int vendorCode = sqlException.getErrorCode();
        return (vendorCode == 1 && normalizedMessage.contains("ORA-00001"))
                || (vendorCode == 12899 && normalizedMessage.contains("ORA-12899"));
    }

    public void updateExecutor(boolean reconnect) throws SQLException, ClassNotFoundException {
        try {
            jdbcStatementExecutor.closeStatements();
        } catch (SQLException | JdbcConnectorException e) {
            if (!reconnect) {
                throw e;
            }
            LOG.error("Close JDBC statement failed on reconnect.", e);
        }
        Connection connection =
                reconnect
                        ? connectionProvider.reestablishConnection()
                        : connectionProvider.getConnection();
        jdbcStatementExecutor.prepareStatements(connection);
        executorConnection = connection;
    }

    /**
     * In a multi-table pooled sink, multiple writers share one {@link Connection} per queue index.
     * When one writer replaces a dead shared connection, sibling writers still hold statements
     * prepared on the old {@code executorConnection} and fail with closed-statement errors. Calling
     * {@code reestablishConnection()} again would tear down the healthy replacement connection just
     * established by the sibling, causing a cascading reconnect storm across all tables on the same
     * queue index.
     */
    @Nullable private Connection findHealthyReplacementConnection() {
        if (executorConnection == null) {
            return null;
        }
        try {
            Connection current = connectionProvider.getConnection();
            if (current == null || current == executorConnection) {
                return null;
            }
            if (connectionProvider.isConnectionValid()) {
                Connection latest = connectionProvider.getConnection();
                return latest != null && latest != executorConnection ? latest : null;
            }
            return null;
        } catch (Exception e) {
            LOG.warn(
                    "Failed to inspect current JDBC connection before reconnect{}; falling back to"
                            + " reestablishConnection().",
                    tableSuffix(),
                    e);
            return null;
        }
    }

    private void refreshExecutorOnCurrentConnection(Connection currentConnection)
            throws SQLException {
        try {
            jdbcStatementExecutor.closeStatements();
        } catch (SQLException | JdbcConnectorException e) {
            LOG.warn(
                    "Close stale JDBC statement failed while refreshing on current shared"
                            + " connection{}.",
                    tableSuffix(),
                    e);
        }
        jdbcStatementExecutor.prepareStatements(currentConnection);
        executorConnection = currentConnection;
    }

    private boolean shouldRefreshExecutor(List<SQLException> sqlExceptions) throws SQLException {
        // BatchUpdateException often stores the vendor SQLException in nextException.
        return isConnectionLost(sqlExceptions) || !connectionProvider.isConnectionValid();
    }

    private boolean hasConnectionErrorSqlState(List<SQLException> sqlExceptions) {
        for (SQLException sqlException : sqlExceptions) {
            String sqlState = sqlException.getSQLState();
            if (sqlState != null && sqlState.startsWith("08")) {
                return true;
            }
        }
        return false;
    }

    private boolean isStatementClosed(List<SQLException> sqlExceptions) {
        for (SQLException sqlException : sqlExceptions) {
            if (isStatementClosed(sqlException)) {
                return true;
            }
        }
        return false;
    }

    private boolean isStatementClosed(SQLException sqlException) {
        String exceptionClassName =
                sqlException.getClass().getSimpleName().toLowerCase(Locale.ROOT);
        if (exceptionClassName.contains("statementisclosedexception")) {
            return true;
        }

        String message = sqlException.getMessage();
        if (message == null) {
            return false;
        }

        String normalizedMessage = message.toLowerCase(Locale.ROOT);
        // SQL Server may report a closed statement handle without using "closed".
        // PostgreSQL reports "This statement has been closed."
        return normalizedMessage.contains("statement closed")
                || normalizedMessage.contains("statement is closed")
                || normalizedMessage.contains("has been closed")
                || normalizedMessage.contains("statement handle is not executing")
                || normalizedMessage.contains("statement handle is closed");
    }

    /**
     * A factory for creating {@link JdbcBatchStatementExecutor} instance.
     *
     * @param <T> The type of instance.
     */
    public interface StatementExecutorFactory<T extends JdbcBatchStatementExecutor<?>>
            extends Supplier<T>, Serializable {}
}
