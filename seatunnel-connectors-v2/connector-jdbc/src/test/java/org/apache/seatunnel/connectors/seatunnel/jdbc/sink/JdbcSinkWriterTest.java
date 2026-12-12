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

import org.apache.seatunnel.api.common.error.RowErrorCollector;
import org.apache.seatunnel.api.common.error.RowErrorEvent;
import org.apache.seatunnel.api.sink.MultiTableResourceManager;
import org.apache.seatunnel.api.sink.SchemaSaveMode;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.CreateTableEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.JdbcOutputFormat;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcConnectionValidationUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcTransactionStateManager;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.converter.JdbcRowConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.JdbcBatchStatementExecutor;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Savepoint;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests JDBC sink writer helper behavior. */
class JdbcSinkWriterTest {

    /** Runtime CREATE honors schema save modes and cannot redirect DDL to source metadata. */
    @Test
    void testRuntimeCreateHonorsSaveModeAndResolvedTarget() throws Exception {
        for (SchemaSaveMode mode : SchemaSaveMode.values()) {
            JdbcSinkWriter writer = Mockito.spy(createWriterWithoutRowErrorCollector(true));
            CatalogTable target = runtimeTable("test_db", "test_table", writer.tableSchema);
            CatalogTable source = runtimeTable("source_db", "source_table", writer.tableSchema);
            Map<TablePath, CatalogTable> tables = new HashMap<>();
            Catalog catalog = runtimeCatalog(tables);
            Mockito.doReturn(Optional.of(catalog)).when(writer).findCatalog();
            writer.configureRuntimeTableCreation(target, mode);
            CreateTableEvent event = new CreateTableEvent(source.getTableId(), source);

            if (mode == SchemaSaveMode.ERROR_WHEN_SCHEMA_NOT_EXIST) {
                JdbcConnectorException error =
                        Assertions.assertThrows(
                                JdbcConnectorException.class,
                                () -> writer.applySchemaChange(event));
                Assertions.assertTrue(
                        error.getCause().getMessage().contains("sink table not exist"));
                Assertions.assertEquals(Collections.emptyMap(), tables);
            } else {
                writer.applySchemaChange(event);
                Assertions.assertEquals(
                        mode == SchemaSaveMode.IGNORE
                                ? Collections.emptyMap()
                                : Collections.singletonMap(target.getTablePath(), target),
                        tables);
            }
            writer.close();
        }
    }

    /**
     * Replayed CREATE must not replace a pre-existing target, even with RECREATE_SCHEMA configured.
     */
    @Test
    void testRuntimeCreateReplayKeepsExistingTarget() throws Exception {
        for (SchemaSaveMode mode : SchemaSaveMode.values()) {
            JdbcSinkWriter writer = Mockito.spy(createWriterWithoutRowErrorCollector(true));
            CatalogTable target = runtimeTable("test_db", "test_table", writer.tableSchema);
            CatalogTable existing = runtimeTable("test_db", "test_table", writer.tableSchema);
            Map<TablePath, CatalogTable> tables = new HashMap<>();
            tables.put(existing.getTablePath(), existing);
            Mockito.doReturn(Optional.of(runtimeCatalog(tables))).when(writer).findCatalog();
            writer.configureRuntimeTableCreation(target, mode);
            CatalogTable source = runtimeTable("source_db", "orders", writer.tableSchema);
            CreateTableEvent event = new CreateTableEvent(source.getTableId(), source);

            writer.applySchemaChange(event);
            writer.applySchemaChange(event);

            Assertions.assertEquals(1, tables.size());
            Assertions.assertSame(existing, tables.get(target.getTablePath()));
            Assertions.assertSame(target.getTableSchema(), writer.tableSchema);
            writer.close();
        }
    }

    private static CatalogTable runtimeTable(String database, String table, TableSchema schema) {
        return CatalogTable.of(
                TableIdentifier.of("jdbc", database, null, table),
                schema,
                new HashMap<>(),
                Collections.emptyList(),
                null);
    }

    /**
     * Records target metadata while making any destructive runtime DDL/data operation fail the
     * test.
     */
    private static Catalog runtimeCatalog(Map<TablePath, CatalogTable> tables) {
        Catalog catalog = mock(Catalog.class);
        when(catalog.tableExists(any()))
                .thenAnswer(call -> tables.containsKey(call.getArgument(0)));
        when(catalog.databaseExists(anyString())).thenReturn(true);
        Mockito.doAnswer(
                        call -> {
                            tables.put(call.getArgument(0), call.getArgument(1));
                            return null;
                        })
                .when(catalog)
                .createTable(any(), any(), Mockito.eq(true), Mockito.anyBoolean());
        Mockito.doThrow(new AssertionError("Runtime replay must not drop tables"))
                .when(catalog)
                .dropTable(any(), Mockito.anyBoolean());
        Mockito.doThrow(new AssertionError("Runtime replay must not truncate data"))
                .when(catalog)
                .truncateTable(any(), Mockito.anyBoolean());
        Mockito.doThrow(new AssertionError("Runtime replay must not execute custom data SQL"))
                .when(catalog)
                .executeSql(any(), anyString());
        return catalog;
    }

    @Test
    void testLegacyConstructorSignatureIsKept() throws Exception {
        Constructor<JdbcSinkWriter> constructor =
                JdbcSinkWriter.class.getConstructor(
                        TablePath.class,
                        JdbcDialect.class,
                        JdbcSinkConfig.class,
                        TableSchema.class,
                        TableSchema.class,
                        Integer.class);

        Assertions.assertNotNull(constructor);
    }

    @Test
    void testPendingRowsAreReportedAndClearedAfterAutoCommitAutoFlush() throws Exception {
        AtomicInteger successCount = new AtomicInteger();
        JdbcSinkWriter writer = createWriterWithRowErrorCollector(true, successCount);
        List<SeaTunnelRow> pendingRows = new ArrayList<>();
        pendingRows.add(new SeaTunnelRow(new Object[] {1}));
        setPendingRows(writer, pendingRows);

        invokeReportAndClearPendingRowsIfCommitted(writer, true);

        Assertions.assertTrue(getPendingRows(writer).isEmpty());
        Assertions.assertEquals(1, successCount.get());
    }

    @Test
    void testTransactionalAutoFlushUsesSavepointWithoutCommit() throws Exception {
        AtomicInteger successCount = new AtomicInteger();
        WriterFixture fixture = createWriterFixture(false, successCount);
        JdbcSinkWriter writer = fixture.writer;
        List<SeaTunnelRow> pendingRows = new ArrayList<>();
        pendingRows.add(new SeaTunnelRow(new Object[] {1}));
        setPendingRows(writer, pendingRows);

        invokeReportAndClearPendingRowsIfCommitted(writer, true);

        Assertions.assertTrue(getPendingRows(writer).isEmpty());
        Assertions.assertEquals(1, successCount.get());
        verify(fixture.connection, times(1)).setSavepoint();
        verify(fixture.connection, never()).commit();
    }

    @Test
    void testTransactionalAutoFlushKeepsPendingRowsWhenSavepointsUnsupported() throws Exception {
        AtomicInteger successCount = new AtomicInteger();
        WriterFixture fixture = createWriterFixture(false, false, successCount);
        JdbcSinkWriter writer = fixture.writer;
        List<SeaTunnelRow> pendingRows = new ArrayList<>();
        pendingRows.add(new SeaTunnelRow(new Object[] {1}));
        setPendingRows(writer, pendingRows);

        invokeReportAndClearPendingRowsIfCommitted(writer, true);

        Assertions.assertEquals(1, getPendingRows(writer).size());
        Assertions.assertEquals(0, successCount.get());
        verify(fixture.connection, never()).setSavepoint();
        verify(fixture.connection, never()).commit();
    }

    @Test
    void testTransactionalRollbackUsesLastSuccessfulSavepoint() throws Exception {
        AtomicInteger successCount = new AtomicInteger();
        WriterFixture fixture = createWriterFixture(false, successCount);
        JdbcSinkWriter writer = fixture.writer;
        List<SeaTunnelRow> pendingRows = new ArrayList<>();
        pendingRows.add(new SeaTunnelRow(new Object[] {1}));
        setPendingRows(writer, pendingRows);

        invokeReportAndClearPendingRowsIfCommitted(writer, true);
        invokeRollbackIfNeeded(writer);

        verify(fixture.connection, times(1)).rollback(fixture.savepoint);
        verify(fixture.connection, never()).rollback();
        Assertions.assertFalse(hasSavepointBoundary(writer));
    }

    @Test
    void testTransactionalCommitClearsSavepointBoundary() throws Exception {
        AtomicInteger successCount = new AtomicInteger();
        WriterFixture fixture = createWriterFixture(false, successCount);
        JdbcSinkWriter writer = fixture.writer;
        List<SeaTunnelRow> pendingRows = new ArrayList<>();
        pendingRows.add(new SeaTunnelRow(new Object[] {1}));
        setPendingRows(writer, pendingRows);

        invokeReportAndClearPendingRowsIfCommitted(writer, true);
        invokeCommitIfNeeded(writer);

        verify(fixture.connection, times(1)).commit();
        Assertions.assertFalse(hasSavepointBoundary(writer));
    }

    @Test
    void testCommittedAutoFlushDoesNotCreateSavepoint() throws Exception {
        AtomicInteger successCount = new AtomicInteger();
        WriterFixture fixture = createWriterFixture(false, successCount);
        fixture.writer.commitOnFlush = true;
        List<SeaTunnelRow> pendingRows = new ArrayList<>();
        pendingRows.add(new SeaTunnelRow(new Object[] {1}));
        setPendingRows(fixture.writer, pendingRows);
        invokeReportAndClearPendingRowsIfCommitted(fixture.writer, true);
        Assertions.assertEquals(1, successCount.get());
        Assertions.assertTrue(getPendingRows(fixture.writer).isEmpty());
        verify(fixture.connection, never()).setSavepoint();
    }

    @Test
    void testCommitFailureIsNotClassifiedAsRowError() throws Exception {
        JdbcSinkWriter writer = createWriterWithRowErrorCollector(false);
        JdbcOutputFormat outputFormat = mock(JdbcOutputFormat.class);
        when(outputFormat.hasCommitFailed()).thenReturn(true);
        setOutputFormat(writer, outputFormat);
        Assertions.assertEquals(
                org.apache.seatunnel.api.common.error.RowErrorClassification.SYSTEM_ERROR,
                writer.classifyRowError(
                        new SQLException("commit failed", "23000"),
                        new SeaTunnelRow(new Object[] {1})));
    }

    @Test
    void testNonCollectorWriteDoesNotClearBatchOnRowLevelError() throws Exception {
        JdbcSinkWriter writer = createWriterWithoutRowErrorCollector();
        JdbcOutputFormat outputFormat = mock(JdbcOutputFormat.class);
        setOutputFormat(writer, outputFormat);
        setIsOpen(writer, true);
        JdbcConnectorException rowLevelError =
                new JdbcConnectorException(
                        CommonErrorCodeDeprecated.SQL_OPERATION_FAILED,
                        "Writing records to JDBC failed.",
                        new SQLException("data too long", "22001"));
        doThrow(rowLevelError).when(outputFormat).writeRecord(any());

        JdbcConnectorException thrown =
                Assertions.assertThrows(
                        JdbcConnectorException.class,
                        () -> writer.write(new SeaTunnelRow(new Object[] {1})));

        Assertions.assertSame(rowLevelError, thrown);
        verify(outputFormat, never()).clearBatchSilently();
    }

    /**
     * A batch with a valid row, a duplicate key and another valid row fails at close. On a
     * manual-commit connection with savepoints, the batch is rolled back and written again row by
     * row: only the duplicate is reported, and both valid rows are committed.
     */
    @Test
    void testRowErrorReplayWritesTheValidRowsOfAFailedBatchAtClose() throws Exception {
        ReplayFixture fixture = createReplayFixture(false, true, true, 100);
        fixture.writer.write(row(1, "ok1"));
        fixture.writer.write(row(1, "dup1"));
        fixture.writer.write(row(2, "ok2"));

        fixture.writer.close();

        Assertions.assertEquals(Arrays.asList("1 ok1", "2 ok2"), fixture.table.committed());
        Assertions.assertEquals(
                Collections.singletonList("CLOSE 1 dup1 23000"), fixture.reportedErrors());
        Assertions.assertEquals(Arrays.asList("1 ok1", "2 ok2"), fixture.reportedWrites());
        // The failed batch is rolled back whole, then only the duplicate row to its savepoint.
        verify(fixture.table.connection, times(1)).rollback();
        verify(fixture.table.connection, times(1)).rollback(any(Savepoint.class));
        verify(fixture.table.connection, times(1)).commit();
    }

    /**
     * Without checkpointing every flush commits, so each replayed row is committed on its own and a
     * failing row is rolled back alone without a savepoint.
     */
    @Test
    void testRowErrorReplayCommitsEachRowWhenCheckpointingIsDisabled() throws Exception {
        ReplayFixture fixture = createReplayFixture(false, true, false, 100);
        fixture.writer.write(row(1, "ok1"));
        fixture.writer.write(row(1, "dup1"));
        fixture.writer.write(row(2, "ok2"));

        fixture.writer.close();

        Assertions.assertEquals(Arrays.asList("1 ok1", "2 ok2"), fixture.table.committed());
        Assertions.assertEquals(
                Collections.singletonList("CLOSE 1 dup1 23000"), fixture.reportedErrors());
        Assertions.assertEquals(Arrays.asList("1 ok1", "2 ok2"), fixture.reportedWrites());
        verify(fixture.table.connection, never()).setSavepoint();
    }

    /**
     * A batch that fails during write() is rolled back to the savepoint of the previous batch,
     * which stays in the transaction. The replayed rows get a new savepoint boundary, and the
     * checkpoint commits all valid rows.
     */
    @Test
    void testRowErrorReplayKeepsTheEarlierBatchBehindItsSavepoint() throws Exception {
        ReplayFixture fixture = createReplayFixture(false, true, true, 2);
        fixture.writer.write(row(1, "a"));
        fixture.writer.write(row(2, "b"));
        fixture.writer.write(row(3, "c"));
        fixture.writer.write(row(1, "dup"));
        fixture.writer.write(row(4, "d"));

        fixture.writer.prepareCommit(1L);

        Assertions.assertEquals(
                Arrays.asList("1 a", "2 b", "3 c", "4 d"), fixture.table.committed());
        Assertions.assertEquals(
                Collections.singletonList("WRITE 1 dup 23000"), fixture.reportedErrors());
        Assertions.assertEquals(
                Arrays.asList("1 a", "2 b", "3 c", "4 d"), fixture.reportedWrites());
        verify(fixture.table.connection, never()).rollback();
        verify(fixture.table.connection, times(2)).rollback(any(Savepoint.class));
    }

    /**
     * Two batches fail in one checkpoint interval. The second rollback must stop at the boundary
     * taken after the first replay, so the rows written by the first replay, already reported as
     * written, stay in the transaction.
     */
    @Test
    void testSecondFailedBatchKeepsTheRowsOfTheFirstReplay() throws Exception {
        ReplayFixture fixture = createReplayFixture(false, true, true, 3);
        fixture.writer.write(row(1, "a"));
        fixture.writer.write(row(1, "dup1"));
        fixture.writer.write(row(2, "b"));
        fixture.writer.write(row(3, "c"));
        fixture.writer.write(row(3, "dup3"));
        fixture.writer.write(row(4, "d"));

        fixture.writer.prepareCommit(1L);

        Assertions.assertEquals(
                Arrays.asList("1 a", "2 b", "3 c", "4 d"), fixture.table.committed());
        Assertions.assertEquals(
                Arrays.asList("WRITE 1 dup1 23000", "WRITE 3 dup3 23000"),
                fixture.reportedErrors());
        Assertions.assertEquals(
                Arrays.asList("1 a", "2 b", "3 c", "4 d"), fixture.reportedWrites());
    }

    /**
     * With auto-commit, the rows before the failing statement can already be committed, so the
     * batch is not written again: every row is reported as before, including a row that is in the
     * table.
     */
    @Test
    void testAutoCommitBatchFailureIsReportedWholeAndNotReplayed() throws Exception {
        ReplayFixture fixture = createReplayFixture(true, true, true, 100);
        fixture.writer.write(row(1, "ok1"));
        fixture.writer.write(row(1, "dup1"));
        fixture.writer.write(row(2, "ok2"));

        fixture.writer.close();

        Assertions.assertEquals(Collections.singletonList("1 ok1"), fixture.table.committed());
        Assertions.assertEquals(
                Arrays.asList("CLOSE 1 ok1 23000", "CLOSE 1 dup1 23000", "CLOSE 2 ok2 23000"),
                fixture.reportedErrors());
        Assertions.assertTrue(fixture.reportedWrites().isEmpty());
        verify(fixture.table.statement, times(1)).executeBatch();
    }

    /** Without savepoints one failing row cannot be undone alone, so the batch is not replayed. */
    @Test
    void testBatchFailureIsNotReplayedWithoutSavepointSupport() throws Exception {
        ReplayFixture fixture = createReplayFixture(false, false, true, 100);
        fixture.writer.write(row(1, "ok1"));
        fixture.writer.write(row(1, "dup1"));
        fixture.writer.write(row(2, "ok2"));

        fixture.writer.close();

        Assertions.assertTrue(fixture.table.committed().isEmpty());
        Assertions.assertEquals(
                Arrays.asList("CLOSE 1 ok1 23000", "CLOSE 1 dup1 23000", "CLOSE 2 ok2 23000"),
                fixture.reportedErrors());
        verify(fixture.table.statement, times(1)).executeBatch();
    }

    /**
     * When the rollback also discarded a batch that another writer flushed on the shared
     * connection, the interval cannot commit any more, so the batch is not written again and the
     * writer fails as before.
     */
    @Test
    void testBatchFailureIsNotReplayedAfterAnotherWritersBatchWasRolledBack() throws Exception {
        JdbcTransactionStateManager sharedState = new JdbcTransactionStateManager();
        ReplayFixture fixture = createReplayFixture(false, true, true, 100, sharedState, true);
        sharedState.recordFlush(new Object(), fixture.table.connection);
        fixture.writer.write(row(1, "ok1"));
        fixture.writer.write(row(1, "dup1"));
        fixture.writer.write(row(2, "ok2"));

        Assertions.assertThrows(IOException.class, fixture.writer::close);

        Assertions.assertTrue(fixture.table.committed().isEmpty());
        Assertions.assertEquals(
                Arrays.asList("CLOSE 1 ok1 23000", "CLOSE 1 dup1 23000", "CLOSE 2 ok2 23000"),
                fixture.reportedErrors());
        verify(fixture.table.statement, times(1)).executeBatch();
        verify(fixture.table.connection, never()).commit();
    }

    /** Without an error handler a row-level error still fails the writer, with nothing written. */
    @Test
    void testBatchFailureWithoutErrorHandlerStillFailsTheWriter() throws Exception {
        ReplayFixture fixture =
                createReplayFixture(
                        false, true, true, 100, new JdbcTransactionStateManager(), false);
        fixture.writer.write(row(1, "ok1"));
        fixture.writer.write(row(1, "dup1"));
        fixture.writer.write(row(2, "ok2"));

        Assertions.assertThrows(JdbcConnectorException.class, fixture.writer::close);

        Assertions.assertTrue(fixture.table.committed().isEmpty());
        verify(fixture.table.statement, times(1)).executeBatch();
        verify(fixture.table.connection, times(1)).rollback();
        verify(fixture.table.connection, never()).commit();
    }

    /**
     * A replayed row that fails with an error other than a row-level data error rolls back the
     * transaction and fails the writer, so no part of the batch is committed.
     */
    @Test
    void testReplayFailureThatIsNotARowErrorRollsBackAndFailsTheWriter() throws Exception {
        ReplayFixture fixture = createReplayFixture(false, true, true, 100);
        fixture.table.systemErrorIds.add(2);
        fixture.writer.write(row(1, "ok1"));
        fixture.writer.write(row(1, "dup1"));
        fixture.writer.write(row(2, "boom"));

        // The output format's close() rethrows the stored flush failure of the replayed row.
        Exception thrown = Assertions.assertThrows(Exception.class, fixture.writer::close);
        Assertions.assertEquals("HY000", sqlStateOf(thrown));

        Assertions.assertTrue(fixture.table.committed().isEmpty());
        Assertions.assertEquals(
                Collections.singletonList("CLOSE 1 dup1 23000"), fixture.reportedErrors());
        Assertions.assertTrue(fixture.reportedWrites().isEmpty());
        verify(fixture.table.connection, never()).commit();
    }

    /** Verifies that Xugu pools use a validation query compatible with the driver. */
    @Test
    void testApplyConnectionValidationSetsXuguValidationQuery() {
        HikariDataSource dataSource = new HikariDataSource();
        JdbcConnectionConfig jdbcConnectionConfig =
                JdbcConnectionConfig.builder()
                        .driverName(JdbcConnectionValidationUtils.XUGU_DRIVER)
                        .url("jdbc:xugu://localhost:5138/SYSTEM")
                        .build();

        JdbcSinkWriter.applyConnectionValidation(dataSource, jdbcConnectionConfig);

        Assertions.assertEquals(
                JdbcConnectionValidationUtils.XUGU_VALIDATION_QUERY,
                dataSource.getConnectionTestQuery());
        dataSource.close();
    }

    /** Verifies that other drivers keep Hikari's default validation behavior. */
    @Test
    void testApplyConnectionValidationKeepsDefaultDriverValidation() {
        HikariDataSource dataSource = new HikariDataSource();
        JdbcConnectionConfig jdbcConnectionConfig =
                JdbcConnectionConfig.builder()
                        .driverName("org.postgresql.Driver")
                        .url("jdbc:postgresql://localhost:5432/test")
                        .build();

        JdbcSinkWriter.applyConnectionValidation(dataSource, jdbcConnectionConfig);

        Assertions.assertNull(dataSource.getConnectionTestQuery());
        dataSource.close();
    }

    /** Oracle sink ignores user auto_commit=true at runtime to keep failed batches atomic. */
    @Test
    void testOracleSinkResourceManagerUsesManualCommit() {
        JdbcDialect dialect = Mockito.mock(JdbcDialect.class);
        Mockito.when(dialect.dialectName()).thenReturn(DatabaseIdentifier.ORACLE);
        Mockito.when(dialect.getJdbcConnectionProvider(Mockito.any()))
                .thenReturn(Mockito.mock(JdbcConnectionProvider.class));
        Mockito.when(dialect.getRowConverter()).thenReturn(Mockito.mock(JdbcRowConverter.class));

        JdbcConnectionConfig jdbcConnectionConfig =
                JdbcConnectionConfig.builder()
                        .driverName(DummyDriver.class.getName())
                        .url("jdbc:dummy:oracle-auto-commit")
                        .autoCommit(true)
                        .build();
        JdbcSinkConfig jdbcSinkConfig =
                JdbcSinkConfig.builder()
                        .jdbcConnectionConfig(jdbcConnectionConfig)
                        .simpleSql("INSERT INTO TEST_TABLE(ID) VALUES (?)")
                        .build();
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("ID", BasicType.INT_TYPE, 22L, false, null, "ID"))
                        .build();
        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        null,
                        Mockito.mock(SinkWriter.Context.class),
                        dialect,
                        jdbcSinkConfig,
                        tableSchema,
                        tableSchema,
                        null,
                        true);

        MultiTableResourceManager<ConnectionPoolManager> resourceManager =
                writer.initMultiTableResourceManager(1, 1);

        try {
            ConnectionPoolManager connectionPoolManager =
                    resourceManager.getSharedResource().orElseThrow(AssertionError::new);
            Assertions.assertFalse(connectionPoolManager.getConnectionPool().isAutoCommit());
        } finally {
            resourceManager.close();
        }
    }

    /** Oracle single-table sink also ignores user auto_commit=true at runtime. */
    @Test
    void testOracleSinkSingleTableProviderUsesManualCommit() {
        JdbcDialect dialect = Mockito.mock(JdbcDialect.class);
        JdbcConnectionProvider connectionProvider = Mockito.mock(JdbcConnectionProvider.class);
        ArgumentCaptor<JdbcConnectionConfig> configCaptor =
                ArgumentCaptor.forClass(JdbcConnectionConfig.class);
        Mockito.when(dialect.dialectName()).thenReturn(DatabaseIdentifier.ORACLE);
        Mockito.when(dialect.getJdbcConnectionProvider(configCaptor.capture()))
                .thenReturn(connectionProvider);
        Mockito.when(dialect.getRowConverter()).thenReturn(Mockito.mock(JdbcRowConverter.class));

        JdbcConnectionConfig jdbcConnectionConfig =
                JdbcConnectionConfig.builder()
                        .driverName(DummyDriver.class.getName())
                        .url("jdbc:dummy:oracle-single-table")
                        .autoCommit(true)
                        .build();
        JdbcSinkConfig jdbcSinkConfig = buildJdbcSinkConfig(jdbcConnectionConfig);
        TableSchema tableSchema = buildTableSchema();

        new JdbcSinkWriter(
                null,
                Mockito.mock(SinkWriter.Context.class),
                dialect,
                jdbcSinkConfig,
                tableSchema,
                tableSchema,
                null,
                true);

        Assertions.assertTrue(jdbcConnectionConfig.isAutoCommit());
        Assertions.assertFalse(configCaptor.getValue().isAutoCommit());
    }

    /** Close must rollback, not commit, when a previous flush failure is already recorded. */
    @Test
    void testCloseShouldNotCommitAfterKnownFlushFailure() throws Exception {
        JdbcDialect dialect = Mockito.mock(JdbcDialect.class);
        JdbcConnectionProvider connectionProvider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(dialect.dialectName()).thenReturn(DatabaseIdentifier.POSTGRESQL);
        Mockito.when(dialect.getJdbcConnectionProvider(Mockito.any()))
                .thenReturn(connectionProvider);
        Mockito.when(dialect.getRowConverter()).thenReturn(Mockito.mock(JdbcRowConverter.class));
        Mockito.when(connectionProvider.getConnection()).thenReturn(connection);
        Mockito.when(connection.getAutoCommit()).thenReturn(false);

        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        null,
                        Mockito.mock(SinkWriter.Context.class),
                        dialect,
                        buildJdbcSinkConfig(
                                JdbcConnectionConfig.builder()
                                        .driverName(DummyDriver.class.getName())
                                        .url("jdbc:dummy:close-flush-failure")
                                        .autoCommit(false)
                                        .build()),
                        buildTableSchema(),
                        buildTableSchema(),
                        null,
                        true);
        JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> outputFormat =
                Mockito.mock(JdbcOutputFormat.class);
        writer.outputFormat = outputFormat;
        writer.isOpen = true;
        Mockito.doThrow(new RuntimeException("previous flush failed"))
                .when(outputFormat)
                .checkFlushException();

        Assertions.assertThrows(JdbcConnectorException.class, writer::close);

        Mockito.verify(outputFormat, Mockito.never()).flush();
        Mockito.verify(connection, Mockito.never()).commit();
        Mockito.verify(connection).rollback();
        Mockito.verify(outputFormat).close();
    }

    /**
     * In row-error mode, a commit that fails for a reason other than a row-level data error must
     * roll back before close() closes the connection. Some drivers commit an open transaction on
     * close, which would commit a partial result.
     */
    @Test
    void testRowErrorCloseRollsBackBeforeClosingWhenCommitIsRefused() throws Exception {
        WriterFixture fixture = createWriterFixture(false, new AtomicInteger());
        JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> outputFormat =
                Mockito.mock(JdbcOutputFormat.class);
        setOutputFormat(fixture.writer, outputFormat);
        setIsOpen(fixture.writer, true);
        doThrow(
                        new JdbcConnectorException(
                                JdbcConnectorErrorCode.TRANSACTION_OPERATION_FAILED,
                                "flushed batches were lost"))
                .when(outputFormat)
                .checkUncommittedBatchesOn(any());

        Assertions.assertThrows(IOException.class, fixture.writer::close);

        InOrder inOrder = Mockito.inOrder(fixture.connection, outputFormat);
        inOrder.verify(fixture.connection).rollback();
        inOrder.verify(outputFormat).close();
        verify(fixture.connection, never()).commit();
    }

    /**
     * A batch_size-triggered flush must carry its own commit when checkpointing (and the engine
     * timer flush) is disabled, or a manual-commit connection such as Oracle would keep every
     * flushed batch in one unbounded transaction until close.
     */
    @Test
    void testBatchSizeFlushCommitsWhenCheckpointDisabled() throws Exception {
        JdbcDialect dialect = Mockito.mock(JdbcDialect.class);
        JdbcConnectionProvider connectionProvider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(dialect.dialectName()).thenReturn(DatabaseIdentifier.ORACLE);
        Mockito.when(dialect.getJdbcConnectionProvider(Mockito.any()))
                .thenReturn(connectionProvider);
        Mockito.when(dialect.getRowConverter()).thenReturn(Mockito.mock(JdbcRowConverter.class));
        Mockito.when(connectionProvider.getConnection()).thenReturn(connection);
        Mockito.when(connection.getAutoCommit()).thenReturn(false);

        JdbcConnectionConfig connectionConfig =
                JdbcConnectionConfig.builder()
                        .driverName(DummyDriver.class.getName())
                        .url("jdbc:dummy:batch-flush-commit")
                        .autoCommit(true)
                        .batchSize(2)
                        .batchIntervalMs(0)
                        .build();
        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        null,
                        Mockito.mock(SinkWriter.Context.class),
                        dialect,
                        buildJdbcSinkConfig(connectionConfig),
                        buildTableSchema(),
                        buildTableSchema(),
                        null,
                        false);
        Assertions.assertTrue(writer.commitOnFlush);

        CountingExecutor executor = new CountingExecutor();
        writer.outputFormat =
                new JdbcOutputFormat<>(connectionProvider, connectionConfig, () -> executor, true);

        // First record stays buffered: no flush and no commit yet.
        writer.write(new SeaTunnelRow(new Object[] {1}));
        Assertions.assertEquals(0, executor.executeBatchCalls);
        Mockito.verify(connection, Mockito.never()).commit();

        // Second record hits batch_size: the internal flush must commit without any
        // prepareCommit, timer flush or close call.
        writer.write(new SeaTunnelRow(new Object[] {2}));
        Assertions.assertEquals(1, executor.executeBatchCalls);
        Mockito.verify(connection, Mockito.times(1)).commit();
        Mockito.verify(connection, Mockito.never()).rollback();
    }

    /** With checkpointing enabled the commit boundary stays at prepareCommit. */
    @Test
    void testBatchSizeFlushDoesNotCommitWhenCheckpointEnabled() throws Exception {
        JdbcDialect dialect = Mockito.mock(JdbcDialect.class);
        JdbcConnectionProvider connectionProvider = Mockito.mock(JdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(dialect.dialectName()).thenReturn(DatabaseIdentifier.ORACLE);
        Mockito.when(dialect.getJdbcConnectionProvider(Mockito.any()))
                .thenReturn(connectionProvider);
        Mockito.when(dialect.getRowConverter()).thenReturn(Mockito.mock(JdbcRowConverter.class));
        Mockito.when(connectionProvider.getConnection()).thenReturn(connection);
        Mockito.when(connection.getAutoCommit()).thenReturn(false);

        JdbcConnectionConfig connectionConfig =
                JdbcConnectionConfig.builder()
                        .driverName(DummyDriver.class.getName())
                        .url("jdbc:dummy:batch-flush-no-commit")
                        .autoCommit(true)
                        .batchSize(2)
                        .batchIntervalMs(0)
                        .build();
        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        null,
                        Mockito.mock(SinkWriter.Context.class),
                        dialect,
                        buildJdbcSinkConfig(connectionConfig),
                        buildTableSchema(),
                        buildTableSchema(),
                        null,
                        true);
        Assertions.assertFalse(writer.commitOnFlush);

        CountingExecutor executor = new CountingExecutor();
        writer.outputFormat =
                new JdbcOutputFormat<>(connectionProvider, connectionConfig, () -> executor, false);

        writer.write(new SeaTunnelRow(new Object[] {1}));
        writer.write(new SeaTunnelRow(new Object[] {2}));

        Assertions.assertEquals(1, executor.executeBatchCalls);
        Mockito.verify(connection, Mockito.never()).commit();
    }

    private static JdbcSinkConfig buildJdbcSinkConfig(JdbcConnectionConfig jdbcConnectionConfig) {
        return JdbcSinkConfig.builder()
                .jdbcConnectionConfig(jdbcConnectionConfig)
                .simpleSql("INSERT INTO TEST_TABLE(ID) VALUES (?)")
                .build();
    }

    private static TableSchema buildTableSchema() {
        return TableSchema.builder()
                .column(PhysicalColumn.of("ID", BasicType.INT_TYPE, 22L, false, null, "ID"))
                .build();
    }

    private static class CountingExecutor implements JdbcBatchStatementExecutor<SeaTunnelRow> {
        private int executeBatchCalls;

        @Override
        public void prepareStatements(Connection connection) {}

        @Override
        public void addToBatch(SeaTunnelRow record) {}

        @Override
        public void executeBatch() {
            executeBatchCalls++;
        }

        @Override
        public void closeStatements() {}
    }

    public static class DummyDriver implements Driver {
        @Override
        public Connection connect(String url, Properties info) {
            return null;
        }

        @Override
        public boolean acceptsURL(String url) {
            return url != null && url.startsWith("jdbc:dummy:");
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
            return new DriverPropertyInfo[0];
        }

        @Override
        public int getMajorVersion() {
            return 1;
        }

        @Override
        public int getMinorVersion() {
            return 0;
        }

        @Override
        public boolean jdbcCompliant() {
            return false;
        }

        @Override
        public Logger getParentLogger() throws SQLFeatureNotSupportedException {
            throw new SQLFeatureNotSupportedException();
        }
    }

    private static JdbcSinkWriter createWriterWithRowErrorCollector(boolean autoCommit) {
        return createWriterWithRowErrorCollector(autoCommit, new AtomicInteger());
    }

    private static JdbcSinkWriter createWriterWithRowErrorCollector(
            boolean autoCommit, AtomicInteger successCount) {
        return createWriterFixture(autoCommit, successCount).writer;
    }

    private static WriterFixture createWriterFixture(
            boolean autoCommit, AtomicInteger successCount) {
        return createWriterFixture(autoCommit, true, successCount);
    }

    private static WriterFixture createWriterFixture(
            boolean autoCommit, boolean supportsSavepoints, AtomicInteger successCount) {
        JdbcConnectionConfig connectionConfig =
                JdbcConnectionConfig.builder().batchSize(100).autoCommit(autoCommit).build();
        JdbcSinkConfig sinkConfig =
                JdbcSinkConfig.builder()
                        .jdbcConnectionConfig(connectionConfig)
                        .database("test_db")
                        .table("test_table")
                        .build();
        JdbcDialect dialect = mock(JdbcDialect.class);
        JdbcConnectionProvider connectionProvider = mock(JdbcConnectionProvider.class);
        Connection connection = mock(Connection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        Savepoint savepoint = mock(Savepoint.class);
        SinkWriter.Context context = mock(SinkWriter.Context.class);
        RowErrorCollector rowErrorCollector =
                new RowErrorCollector() {
                    @Override
                    public void collect(RowErrorEvent event) {}

                    @Override
                    public void collectWriteSuccess(SeaTunnelRow row) {
                        successCount.incrementAndGet();
                    }
                };
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 10L, false, null, ""))
                        .build();

        when(context.getRowErrorCollector()).thenReturn(Optional.of(rowErrorCollector));
        when(dialect.getJdbcConnectionProvider(connectionConfig)).thenReturn(connectionProvider);
        when(dialect.getRowConverter()).thenReturn(mock(JdbcRowConverter.class));
        try {
            when(connectionProvider.getConnection()).thenReturn(connection);
            when(connectionProvider.getOrEstablishConnection()).thenReturn(connection);
            when(connection.prepareStatement(anyString()))
                    .thenReturn(mock(PreparedStatement.class));
            when(connection.getAutoCommit()).thenReturn(autoCommit);
            when(connection.getMetaData()).thenReturn(metaData);
            when(metaData.supportsSavepoints()).thenReturn(supportsSavepoints);
            when(connection.setSavepoint()).thenReturn(savepoint);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to mock JDBC connection", e);
        }
        when(dialect.getInsertIntoStatement(anyString(), anyString(), any()))
                .thenReturn("insert into test_table(id) values(?)");

        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        TablePath.of("test_db", "test_table"),
                        context,
                        dialect,
                        sinkConfig,
                        schema,
                        schema,
                        null);
        return new WriterFixture(writer, connection, savepoint);
    }

    private static JdbcSinkWriter createWriterWithoutRowErrorCollector() throws Exception {
        return createWriterWithoutRowErrorCollector(false);
    }

    private static JdbcSinkWriter createWriterWithoutRowErrorCollector(boolean supportsSchemaChange)
            throws Exception {
        JdbcConnectionConfig connectionConfig =
                JdbcConnectionConfig.builder().batchSize(100).autoCommit(false).build();
        JdbcSinkConfig sinkConfig =
                JdbcSinkConfig.builder()
                        .jdbcConnectionConfig(connectionConfig)
                        .database("test_db")
                        .table("test_table")
                        .build();
        JdbcDialect dialect = mock(JdbcDialect.class);
        when(dialect.supportsSchemaChange()).thenReturn(supportsSchemaChange);
        JdbcConnectionProvider connectionProvider = mock(JdbcConnectionProvider.class);
        Connection connection = mock(Connection.class);
        when(connectionProvider.getOrEstablishConnection()).thenReturn(connection);
        when(connectionProvider.getConnection()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(mock(PreparedStatement.class));
        when(dialect.getRowConverter()).thenReturn(mock(JdbcRowConverter.class));
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 10L, false, null, ""))
                        .build();

        when(dialect.getJdbcConnectionProvider(connectionConfig)).thenReturn(connectionProvider);
        when(dialect.getInsertIntoStatement(anyString(), anyString(), any()))
                .thenReturn("insert into test_table(id) values(?)");

        return new JdbcSinkWriter(
                TablePath.of("test_db", "test_table"),
                null,
                dialect,
                sinkConfig,
                schema,
                schema,
                null);
    }

    private static ReplayFixture createReplayFixture(
            boolean autoCommit,
            boolean supportsSavepoints,
            boolean checkpointEnabled,
            int batchSize)
            throws Exception {
        return createReplayFixture(
                autoCommit,
                supportsSavepoints,
                checkpointEnabled,
                batchSize,
                new JdbcTransactionStateManager(),
                true);
    }

    /**
     * Builds a real writer, output format and statement executor on a {@link FakeTable}. Only the
     * dialect, the connection provider and the row converter are mocked.
     */
    private static ReplayFixture createReplayFixture(
            boolean autoCommit,
            boolean supportsSavepoints,
            boolean checkpointEnabled,
            int batchSize,
            JdbcTransactionStateManager transactionState,
            boolean withErrorHandler)
            throws Exception {
        FakeTable table = new FakeTable(autoCommit, supportsSavepoints);
        JdbcConnectionConfig connectionConfig =
                JdbcConnectionConfig.builder()
                        .batchSize(batchSize)
                        .autoCommit(autoCommit)
                        .maxRetries(0)
                        .build();
        JdbcSinkConfig sinkConfig =
                JdbcSinkConfig.builder()
                        .jdbcConnectionConfig(connectionConfig)
                        .database("test_db")
                        .table("test_table")
                        .build();
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 10L, false, null, ""))
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 10L, true, null, ""))
                        .build();
        JdbcDialect dialect = mock(JdbcDialect.class);
        JdbcConnectionProvider connectionProvider = mock(JdbcConnectionProvider.class);
        JdbcRowConverter rowConverter = mock(JdbcRowConverter.class);
        when(dialect.getJdbcConnectionProvider(any())).thenReturn(connectionProvider);
        when(dialect.getRowConverter()).thenReturn(rowConverter);
        when(dialect.getInsertIntoStatement(anyString(), anyString(), any()))
                .thenReturn("INSERT INTO test_table (id, name) VALUES (:id, :name)");
        when(connectionProvider.getConnection()).thenReturn(table.connection);
        when(connectionProvider.getOrEstablishConnection()).thenReturn(table.connection);
        when(connectionProvider.isConnectionValid()).thenReturn(true);
        when(connectionProvider.getTransactionStateManager())
                .thenReturn(Optional.of(transactionState));
        when(rowConverter.toExternal(any(), any(), any(SeaTunnelRow.class), any()))
                .thenAnswer(
                        invocation -> {
                            SeaTunnelRow row = invocation.getArgument(2);
                            PreparedStatement statement = invocation.getArgument(3);
                            for (int i = 0; i < row.getArity(); i++) {
                                statement.setObject(i + 1, row.getField(i));
                            }
                            return statement;
                        });

        List<RowErrorEvent> errors = new ArrayList<>();
        List<SeaTunnelRow> writes = new ArrayList<>();
        SinkWriter.Context context = null;
        if (withErrorHandler) {
            context = mock(SinkWriter.Context.class);
            RowErrorCollector collector =
                    new RowErrorCollector() {
                        @Override
                        public void collect(RowErrorEvent event) {
                            errors.add(event);
                        }

                        @Override
                        public void collectWriteSuccess(SeaTunnelRow row) {
                            writes.add(row);
                        }
                    };
            when(context.getRowErrorCollector()).thenReturn(Optional.of(collector));
        }
        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        TablePath.of("test_db", "test_table"),
                        context,
                        dialect,
                        sinkConfig,
                        schema,
                        schema,
                        null,
                        checkpointEnabled);
        return new ReplayFixture(writer, table, errors, writes);
    }

    private static SeaTunnelRow row(int id, String name) {
        return new SeaTunnelRow(new Object[] {id, name});
    }

    private static String describe(Object[] fields) {
        return fields[0] + " " + fields[1];
    }

    private static String sqlStateOf(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException && ((SQLException) cause).getSQLState() != null) {
                return ((SQLException) cause).getSQLState();
            }
        }
        return null;
    }

    private static final class ReplayFixture {
        private final JdbcSinkWriter writer;
        private final FakeTable table;
        private final List<RowErrorEvent> errors;
        private final List<SeaTunnelRow> writes;

        private ReplayFixture(
                JdbcSinkWriter writer,
                FakeTable table,
                List<RowErrorEvent> errors,
                List<SeaTunnelRow> writes) {
            this.writer = writer;
            this.table = table;
            this.errors = errors;
            this.writes = writes;
        }

        /** Each reported row error as "phase id name SQLState". */
        private List<String> reportedErrors() {
            return errors.stream()
                    .map(
                            event ->
                                    event.getPhase()
                                            + " "
                                            + describe(event.getRow().getFields())
                                            + " "
                                            + sqlStateOf(event.getError()))
                    .collect(Collectors.toList());
        }

        /** Each row reported as written, as "id name". */
        private List<String> reportedWrites() {
            return writes.stream()
                    .map(row -> describe(row.getFields()))
                    .collect(Collectors.toList());
        }
    }

    /**
     * One table with a primary key on {@code id} and {@code name} limited to 10 characters, with
     * transactions and savepoints. Like MySQL Connector/J without batch rewriting, a batch is
     * applied statement by statement, and the statements before a failing one stay applied: in the
     * open transaction, or committed in auto-commit mode. Savepoints behave as in SQLite and
     * PostgreSQL: a rollback to a savepoint destroys the savepoints taken after it, and releasing a
     * savepoint also destroys them.
     */
    private static final class FakeTable {
        private final List<Object[]> committedRows = new ArrayList<>();
        private final List<Object[]> transactionRows = new ArrayList<>();
        // In creation order; mocks compare by identity.
        private final Map<Savepoint, Integer> savepoints = new LinkedHashMap<>();
        private final List<Object[]> batch = new ArrayList<>();
        private final Object[] parameters = new Object[2];
        // Ids whose statement fails with an error that is not a row-level data error.
        private final Set<Integer> systemErrorIds = new HashSet<>();
        private final Connection connection = mock(Connection.class);
        private final PreparedStatement statement = mock(PreparedStatement.class);
        private final boolean autoCommit;

        private FakeTable(boolean autoCommit, boolean supportsSavepoints) throws SQLException {
            this.autoCommit = autoCommit;
            DatabaseMetaData metaData = mock(DatabaseMetaData.class);
            when(metaData.supportsSavepoints()).thenReturn(supportsSavepoints);
            when(connection.getMetaData()).thenReturn(metaData);
            when(connection.getAutoCommit()).thenReturn(autoCommit);
            when(connection.prepareStatement(anyString())).thenReturn(statement);
            when(connection.setSavepoint())
                    .thenAnswer(
                            invocation -> {
                                Savepoint savepoint = mock(Savepoint.class);
                                savepoints.put(savepoint, transactionRows.size());
                                return savepoint;
                            });
            doAnswer(
                            invocation -> {
                                committedRows.addAll(transactionRows);
                                transactionRows.clear();
                                savepoints.clear();
                                return null;
                            })
                    .when(connection)
                    .commit();
            doAnswer(
                            invocation -> {
                                transactionRows.clear();
                                savepoints.clear();
                                return null;
                            })
                    .when(connection)
                    .rollback();
            doAnswer(
                            invocation -> {
                                Savepoint savepoint = invocation.getArgument(0);
                                int size = dropSavepointsAfter(savepoint);
                                transactionRows.subList(size, transactionRows.size()).clear();
                                return null;
                            })
                    .when(connection)
                    .rollback(any(Savepoint.class));
            doAnswer(
                            invocation -> {
                                Savepoint savepoint = invocation.getArgument(0);
                                dropSavepointsAfter(savepoint);
                                savepoints.remove(savepoint);
                                return null;
                            })
                    .when(connection)
                    .releaseSavepoint(any(Savepoint.class));
            doAnswer(
                            invocation -> {
                                parameters[(int) invocation.getArgument(0) - 1] =
                                        invocation.getArgument(1);
                                return null;
                            })
                    .when(statement)
                    .setObject(anyInt(), any());
            doAnswer(invocation -> batch.add(parameters.clone())).when(statement).addBatch();
            doAnswer(
                            invocation -> {
                                batch.clear();
                                return null;
                            })
                    .when(statement)
                    .clearBatch();
            when(statement.executeBatch()).thenAnswer(invocation -> executeBatch());
        }

        /** Destroys the savepoints taken after {@code savepoint} and returns its row count. */
        private int dropSavepointsAfter(Savepoint savepoint) throws SQLException {
            Integer size = savepoints.get(savepoint);
            if (size == null) {
                throw new SQLException("savepoint does not exist", "3B001");
            }
            boolean after = false;
            Iterator<Savepoint> iterator = savepoints.keySet().iterator();
            while (iterator.hasNext()) {
                Savepoint current = iterator.next();
                if (after) {
                    iterator.remove();
                }
                after |= current == savepoint;
            }
            return size;
        }

        private int[] executeBatch() throws SQLException {
            List<Object[]> rows = new ArrayList<>(batch);
            batch.clear();
            for (int i = 0; i < rows.size(); i++) {
                Object[] row = rows.get(i);
                SQLException error = check(row);
                if (error != null) {
                    throw new BatchUpdateException(
                            error.getMessage(), error.getSQLState(), 0, new int[i], error);
                }
                (autoCommit ? committedRows : transactionRows).add(row);
            }
            return new int[rows.size()];
        }

        private SQLException check(Object[] row) {
            if (systemErrorIds.contains(row[0])) {
                return new SQLException("Lock wait timeout exceeded", "HY000");
            }
            if (((String) row[1]).length() > 10) {
                return new SQLException("Data too long for column 'name'", "22001");
            }
            List<Object[]> existingRows = new ArrayList<>(committedRows);
            existingRows.addAll(transactionRows);
            for (Object[] existing : existingRows) {
                if (existing[0].equals(row[0])) {
                    return new SQLException(
                            "Duplicate entry '" + row[0] + "' for key 'PRIMARY'", "23000");
                }
            }
            return null;
        }

        /** The committed rows as "id name", in commit order. */
        private List<String> committed() {
            return committedRows.stream()
                    .map(JdbcSinkWriterTest::describe)
                    .collect(Collectors.toList());
        }
    }

    private static final class WriterFixture {
        private final JdbcSinkWriter writer;
        private final Connection connection;
        private final Savepoint savepoint;

        private WriterFixture(JdbcSinkWriter writer, Connection connection, Savepoint savepoint) {
            this.writer = writer;
            this.connection = connection;
            this.savepoint = savepoint;
        }
    }

    private static void invokeReportAndClearPendingRowsIfCommitted(
            JdbcSinkWriter writer, boolean autoFlushed) throws Exception {
        // The real auto-flush callback runs only after the output format has been opened.
        writer.outputFormat.open();
        Method method =
                JdbcSinkWriter.class.getDeclaredMethod(
                        "reportAndClearPendingRowsIfCommitted", boolean.class);
        method.setAccessible(true);
        method.invoke(writer, autoFlushed);
    }

    private static void invokeRollbackIfNeeded(JdbcSinkWriter writer) throws Exception {
        Method method = JdbcSinkWriter.class.getDeclaredMethod("rollbackIfNeeded");
        method.setAccessible(true);
        method.invoke(writer);
    }

    private static void invokeCommitIfNeeded(JdbcSinkWriter writer) throws Exception {
        Method method = JdbcSinkWriter.class.getDeclaredMethod("commitIfNeeded");
        method.setAccessible(true);
        method.invoke(writer);
    }

    private static void setPendingRows(JdbcSinkWriter writer, List<SeaTunnelRow> pendingRows)
            throws Exception {
        Field field = JdbcSinkWriter.class.getDeclaredField("pendingRows");
        field.setAccessible(true);
        field.set(writer, pendingRows);
    }

    private static void setOutputFormat(JdbcSinkWriter writer, JdbcOutputFormat outputFormat)
            throws Exception {
        Field field = AbstractJdbcSinkWriter.class.getDeclaredField("outputFormat");
        field.setAccessible(true);
        field.set(writer, outputFormat);
    }

    private static void setIsOpen(JdbcSinkWriter writer, boolean isOpen) throws Exception {
        Field field = AbstractJdbcSinkWriter.class.getDeclaredField("isOpen");
        field.setAccessible(true);
        field.set(writer, isOpen);
    }

    @SuppressWarnings("unchecked")
    private static List<SeaTunnelRow> getPendingRows(JdbcSinkWriter writer) throws Exception {
        Field field = JdbcSinkWriter.class.getDeclaredField("pendingRows");
        field.setAccessible(true);
        return (List<SeaTunnelRow>) field.get(writer);
    }

    private static boolean hasSavepointBoundary(JdbcSinkWriter writer) throws Exception {
        Field outputFormatField = AbstractJdbcSinkWriter.class.getDeclaredField("outputFormat");
        outputFormatField.setAccessible(true);
        Object outputFormat = outputFormatField.get(writer);
        Field stateField = JdbcOutputFormat.class.getDeclaredField("transactionStateManager");
        stateField.setAccessible(true);
        return ((JdbcTransactionStateManager) stateField.get(outputFormat)).hasBoundary();
    }
}
