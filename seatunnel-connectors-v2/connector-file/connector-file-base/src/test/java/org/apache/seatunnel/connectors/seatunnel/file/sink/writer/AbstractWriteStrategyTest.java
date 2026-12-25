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

package org.apache.seatunnel.connectors.seatunnel.file.sink.writer;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.file.config.CompressFormat;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.exception.FileConnectorException;
import org.apache.seatunnel.connectors.seatunnel.file.hadoop.HadoopFileSystemProxy;
import org.apache.seatunnel.connectors.seatunnel.file.sink.config.FileSinkConfig;

import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

class AbstractWriteStrategyTest {

    private static final String TMP_PATH = "/tmp/seatunnel";
    private static final String JOB_ID = "job-1";
    private static final String UUID_PREFIX = "uuid-1";
    private static final String TRANSACTION_ID = "T_job-1_uuid-1_0_1";

    @Test
    void shouldCleanEmptyTransactionParentDirectoriesAfterAbortPrepare() throws Exception {
        TransactionPath transactionPath = newTransactionPath();
        HadoopFileSystemProxy fs = Mockito.mock(HadoopFileSystemProxy.class);
        TestWriteStrategy writeStrategy = newTestWriteStrategy(fs);

        writeStrategy.abortPrepare(TRANSACTION_ID);

        Mockito.verify(fs).deleteFile(transactionPath.transactionDir);
        Mockito.verify(fs).deleteEmptyDirectory(transactionPath.uuidDir);
        Mockito.verify(fs).deleteEmptyDirectory(transactionPath.jobDir);
        Mockito.verify(fs, Mockito.never()).deleteEmptyDirectory(TMP_PATH);
    }

    @Test
    void shouldHandleAbortPrepareCleanupFailures() throws Exception {
        TransactionPath transactionPath = newTransactionPath();
        HadoopFileSystemProxy fs = Mockito.mock(HadoopFileSystemProxy.class);
        Mockito.doThrow(new IOException("cleanup failed"))
                .when(fs)
                .deleteEmptyDirectory(transactionPath.uuidDir);
        TestWriteStrategy cleanupFailureStrategy = newTestWriteStrategy(fs);

        Assertions.assertDoesNotThrow(() -> cleanupFailureStrategy.abortPrepare(TRANSACTION_ID));

        Mockito.verify(fs).deleteFile(transactionPath.transactionDir);
        Mockito.verify(fs).deleteEmptyDirectory(transactionPath.uuidDir);
        Mockito.verify(fs).deleteEmptyDirectory(transactionPath.jobDir);

        fs = Mockito.mock(HadoopFileSystemProxy.class);
        Mockito.doThrow(new IOException("delete failed"))
                .when(fs)
                .deleteFile(transactionPath.transactionDir);
        TestWriteStrategy deleteFailureStrategy = newTestWriteStrategy(fs);

        Assertions.assertThrows(
                FileConnectorException.class,
                () -> deleteFailureStrategy.abortPrepare(TRANSACTION_ID));

        Mockito.verify(fs).deleteFile(transactionPath.transactionDir);
        Mockito.verify(fs, Mockito.never()).deleteEmptyDirectory(Mockito.anyString());
    }

    @Test
    void shouldNotCloseTextOutputStreamWhileWriteIsInProgress() throws Exception {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"name"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        BlockingOutputStream blockingOutputStream = new BlockingOutputStream();
        FSDataOutputStream outputStream = new FSDataOutputStream(blockingOutputStream, null);
        HadoopFileSystemProxy fs = Mockito.mock(HadoopFileSystemProxy.class);
        Mockito.when(fs.getOutputStream(Mockito.anyString())).thenReturn(outputStream);

        TestTextWriteStrategy writeStrategy =
                new TestTextWriteStrategy(newTextFileSinkConfig(rowType));
        writeStrategy.setFileSystemProxy(fs);
        writeStrategy.setCatalogTable(CatalogTableUtil.getCatalogTable("test", rowType));
        writeStrategy.setTransactionContext(JOB_ID, UUID_PREFIX);
        writeStrategy.beginTransaction(1L);

        CompletableFuture<Void> writeFuture =
                CompletableFuture.runAsync(
                        () -> writeStrategy.write(new SeaTunnelRow(new Object[] {"alice"})));
        Assertions.assertTrue(blockingOutputStream.writeStarted.await(5, TimeUnit.SECONDS));

        CompletableFuture<Void> closeFuture =
                CompletableFuture.runAsync(writeStrategy::finishAndCloseFile);
        Assertions.assertFalse(
                blockingOutputStream.closeCalled.await(200, TimeUnit.MILLISECONDS),
                "finishAndCloseFile must wait for the active write to finish before closing files");

        blockingOutputStream.releaseWrite.countDown();
        writeFuture.get(5, TimeUnit.SECONDS);
        closeFuture.get(5, TimeUnit.SECONDS);
        Assertions.assertTrue(blockingOutputStream.closed.get());
    }

    @Test
    void shouldNotAbortPrepareWhileWriteIsInProgress() throws Exception {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"name"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        BlockingOutputStream blockingOutputStream = new BlockingOutputStream();
        FSDataOutputStream outputStream = new FSDataOutputStream(blockingOutputStream, null);
        HadoopFileSystemProxy fs = Mockito.mock(HadoopFileSystemProxy.class);
        Mockito.when(fs.getOutputStream(Mockito.anyString())).thenReturn(outputStream);
        CountDownLatch deleteCalled = new CountDownLatch(1);
        Mockito.doAnswer(
                        invocation -> {
                            deleteCalled.countDown();
                            return null;
                        })
                .when(fs)
                .deleteFile(Mockito.anyString());

        TestTextWriteStrategy writeStrategy =
                new TestTextWriteStrategy(newTextFileSinkConfig(rowType));
        writeStrategy.setFileSystemProxy(fs);
        writeStrategy.setCatalogTable(CatalogTableUtil.getCatalogTable("test", rowType));
        writeStrategy.setTransactionContext(JOB_ID, UUID_PREFIX);
        writeStrategy.beginTransaction(1L);

        CompletableFuture<Void> writeFuture =
                CompletableFuture.runAsync(
                        () -> writeStrategy.write(new SeaTunnelRow(new Object[] {"alice"})));
        Assertions.assertTrue(blockingOutputStream.writeStarted.await(5, TimeUnit.SECONDS));

        CompletableFuture<Void> abortFuture =
                CompletableFuture.runAsync(() -> writeStrategy.abortPrepare(TRANSACTION_ID));
        Assertions.assertFalse(
                deleteCalled.await(200, TimeUnit.MILLISECONDS),
                "abortPrepare must wait for the active write to finish before deleting the"
                        + " transaction directory");

        blockingOutputStream.releaseWrite.countDown();
        writeFuture.get(5, TimeUnit.SECONDS);
        abortFuture.get(5, TimeUnit.SECONDS);
        Assertions.assertTrue(deleteCalled.await(5, TimeUnit.SECONDS));
    }

    @Test
    void generatorPartitionDirWithNullPartitionValue() {
        TestTextWriteStrategy writeStrategy =
                new TestTextWriteStrategy(
                        newPartitionedFileSinkConfig(newPartitionRowType(), null));

        LinkedHashMap<String, List<String>> partitionDirAndValues =
                writeStrategy.generatorPartitionDir(new SeaTunnelRow(new Object[] {1, null}));

        Assertions.assertEquals(
                Collections.singletonList("c_null=null"),
                new ArrayList<>(partitionDirAndValues.keySet()));
        Assertions.assertEquals(
                Collections.singletonList("null"), partitionDirAndValues.get("c_null=null"));
    }

    @Test
    void generatorPartitionDirWithNullPartitionValueAndExpression() {
        // "${k0}/${v0}" renders differently from the default branch on purpose: if the expression
        // were ignored, the directory would be "c_null=null" and the assertion below would fail.
        TestTextWriteStrategy writeStrategy =
                new TestTextWriteStrategy(
                        newPartitionedFileSinkConfig(newPartitionRowType(), "${k0}/${v0}"));

        LinkedHashMap<String, List<String>> partitionDirAndValues =
                writeStrategy.generatorPartitionDir(new SeaTunnelRow(new Object[] {1, null}));

        Assertions.assertEquals(
                Collections.singletonList("c_null/null"),
                new ArrayList<>(partitionDirAndValues.keySet()));
        Assertions.assertEquals(
                Collections.singletonList("null"), partitionDirAndValues.get("c_null/null"));
    }

    @Test
    void generatorPartitionDirKeepsNonNullPartitionValue() {
        TestTextWriteStrategy writeStrategy =
                new TestTextWriteStrategy(
                        newPartitionedFileSinkConfig(newPartitionRowType(), null));

        LinkedHashMap<String, List<String>> partitionDirAndValues =
                writeStrategy.generatorPartitionDir(new SeaTunnelRow(new Object[] {1, "alice"}));

        Assertions.assertEquals(
                Collections.singletonList("c_null=alice"),
                new ArrayList<>(partitionDirAndValues.keySet()));
        Assertions.assertEquals(
                Collections.singletonList("alice"), partitionDirAndValues.get("c_null=alice"));
    }

    @Test
    void shouldReuseOneFilePathForAllRowsOfANonPartitionedTable() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        TestTextWriteStrategy writeStrategy =
                Mockito.spy(new TestTextWriteStrategy(newTextFileSinkConfig(rowType)));
        writeStrategy.setTransactionContext(JOB_ID, UUID_PREFIX);
        writeStrategy.beginTransaction(1L);

        String firstFilePath =
                writeStrategy.getOrCreateFilePathBeingWritten(
                        new SeaTunnelRow(new Object[] {1, "alice"}));
        String secondFilePath =
                writeStrategy.getOrCreateFilePathBeingWritten(
                        new SeaTunnelRow(new Object[] {2, "bob"}));

        Assertions.assertEquals(firstFilePath, secondFilePath);
        Assertions.assertEquals(writeStrategy.createFilePathWithoutPartition(), firstFilePath);
        Assertions.assertEquals(
                String.join(
                        File.separator,
                        newTransactionPath().transactionDir,
                        FileBaseSinkOptions.NON_PARTITION,
                        "T_job-1_uuid-1_0_1_0.txt"),
                firstFilePath);
        // The partition directory is a constant for such a table: deriving it from the row would
        // allocate a map, a key-set array and a key string per written row for nothing.
        Mockito.verify(writeStrategy, Mockito.never()).generatorPartitionDir(Mockito.any());
    }

    @Test
    void shouldResolveOneFilePathPerPartitionValue() {
        TestTextWriteStrategy writeStrategy =
                Mockito.spy(
                        new TestTextWriteStrategy(
                                newPartitionedFileSinkConfig(newPartitionRowType(), null)));
        writeStrategy.setTransactionContext(JOB_ID, UUID_PREFIX);
        writeStrategy.beginTransaction(1L);

        String aliceFilePath =
                writeStrategy.getOrCreateFilePathBeingWritten(
                        new SeaTunnelRow(new Object[] {1, "alice"}));
        String bobFilePath =
                writeStrategy.getOrCreateFilePathBeingWritten(
                        new SeaTunnelRow(new Object[] {2, "bob"}));
        String aliceAgain =
                writeStrategy.getOrCreateFilePathBeingWritten(
                        new SeaTunnelRow(new Object[] {3, "alice"}));

        Assertions.assertNotEquals(aliceFilePath, bobFilePath);
        Assertions.assertEquals(aliceFilePath, aliceAgain);
        Assertions.assertTrue(aliceFilePath.contains("c_null=alice"), aliceFilePath);
        Assertions.assertTrue(bobFilePath.contains("c_null=bob"), bobFilePath);
        // Partitioned tables still derive the directory from each row.
        Mockito.verify(writeStrategy, Mockito.times(3)).generatorPartitionDir(Mockito.any());
    }

    @Test
    void shouldKeepAnOverriddenPartitionDirGeneratorOnTheUnpartitionedPath() {
        TestWriteStrategy plain =
                new TestWriteStrategy(newTextFileSinkConfig(newPartitionRowType()));
        Assertions.assertTrue(
                plain.canSkipPartitionDirGeneration(),
                "the default generator maps an unpartitioned row to one directory");

        CustomPartitionDirStrategy custom =
                new CustomPartitionDirStrategy(newTextFileSinkConfig(newPartitionRowType()));
        Assertions.assertFalse(
                custom.canSkipPartitionDirGeneration(),
                "a subclass that derives its own partition directory must still be called");
    }

    @Test
    void shouldNotCloseOrcWriterWhileWriteIsInProgress() throws Exception {
        assertCloseWaitsForColumnarWrite(Mockito.spy(new OrcWriteStrategy(newFileSinkConfig())));
    }

    @Test
    void shouldNotCloseParquetWriterWhileWriteIsInProgress() throws Exception {
        assertCloseWaitsForColumnarWrite(
                Mockito.spy(new ParquetWriteStrategy(newFileSinkConfig())));
    }

    private static void assertCloseWaitsForColumnarWrite(AbstractWriteStrategy<?> strategy)
            throws Exception {
        CountDownLatch writeStarted = new CountDownLatch(1);
        CountDownLatch releaseWrite = new CountDownLatch(1);
        CountDownLatch closeStarted = new CountDownLatch(1);
        CountDownLatch closeFinished = new CountDownLatch(1);
        RuntimeException stopWrite = new RuntimeException("stop after writer lock probe");
        Mockito.doAnswer(
                        invocation -> {
                            writeStarted.countDown();
                            if (!releaseWrite.await(5, TimeUnit.SECONDS)) {
                                throw new AssertionError("write was not released");
                            }
                            throw stopWrite;
                        })
                .when(strategy)
                .getOrCreateFilePathBeingWritten(Mockito.any());
        CompletableFuture<Void> write =
                CompletableFuture.runAsync(
                        () -> {
                            RuntimeException failure =
                                    Assertions.assertThrows(
                                            RuntimeException.class,
                                            () ->
                                                    strategy.write(
                                                            new SeaTunnelRow(
                                                                    new Object[] {"row"})));
                            Assertions.assertSame(stopWrite, failure);
                        });
        CompletableFuture<Void> close = null;
        try {
            Assertions.assertTrue(writeStarted.await(5, TimeUnit.SECONDS));
            close =
                    CompletableFuture.runAsync(
                            () -> {
                                closeStarted.countDown();
                                strategy.finishAndCloseFile();
                                closeFinished.countDown();
                            });
            Assertions.assertTrue(closeStarted.await(5, TimeUnit.SECONDS));
            Assertions.assertFalse(
                    closeFinished.await(200, TimeUnit.MILLISECONDS),
                    "close must wait for the complete columnar write, not only super.write");
        } finally {
            releaseWrite.countDown();
            write.get(5, TimeUnit.SECONDS);
            if (close != null) {
                close.get(5, TimeUnit.SECONDS);
            }
        }
        Assertions.assertEquals(0, closeFinished.getCount());
    }

    // ── safeProjectedRow ──────────────────────────────────────────────────────────

    private static final SeaTunnelRowType PROJECTION_ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id", "name"},
                    new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});

    @Test
    void shouldSkipTheRowCopyWhenEverySinkColumnIsWrittenInRowOrder() {
        TestTextWriteStrategy writeStrategy =
                new TestTextWriteStrategy(newTextFileSinkConfig(PROJECTION_ROW_TYPE));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "seatunnel"});

        // Nothing is projected away and the built-in text serializer only reads the row inside
        // write, so the write method can serialize the caller's row as is.
        Assertions.assertSame(row, writeStrategy.borrowProjectedRow(row));
    }

    @Test
    void shouldReturnAnOwnedRowToASubclassThatDoesNotBorrow() {
        // The protected helper used to always return an owned row and still does, including for a
        // subclass of a built-in strategy. Borrowing is an explicit decision of a write method that
        // owns its serializer, so an extension that retains a written row cannot silently start
        // sharing the caller's instance.
        TestWriteStrategy writeStrategy =
                new TestWriteStrategy(newTextFileSinkConfig(PROJECTION_ROW_TYPE));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "seatunnel"});

        SeaTunnelRow projected = writeStrategy.safeProjectedRow(row);

        Assertions.assertNotSame(row, projected);
        Assertions.assertEquals(1, projected.getField(0));
        Assertions.assertEquals("seatunnel", projected.getField(1));
        row.setField(1, "mutated");
        Assertions.assertEquals(
                "seatunnel",
                projected.getField(1),
                "mutating the caller's row must not change the projected row");
    }

    @Test
    void shouldKeepTheOwnedRowForASubclassOfABuiltInStrategy() {
        // A subclass of an opt-in built-in inherits the borrowing only when it also inherits the
        // built-in write method. A subclass that writes on its own and retains the projected row
        // keeps the historical owned-row contract of safeProjectedRow().
        RetainingTextWriteStrategy writeStrategy =
                new RetainingTextWriteStrategy(newTextFileSinkConfig(PROJECTION_ROW_TYPE));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "before"});

        writeStrategy.write(row);
        row.setField(1, "after");
        writeStrategy.write(row);

        Assertions.assertEquals(2, writeStrategy.retained.size());
        Assertions.assertEquals(
                "before",
                writeStrategy.retained.get(0).getField(1),
                "the retained row must not follow the caller's reused row");
        Assertions.assertEquals("after", writeStrategy.retained.get(1).getField(1));
    }

    @Test
    void shouldProjectTheConfiguredSinkColumnsAndKeepTheRowMetadata() {
        TestWriteStrategy writeStrategy =
                new TestWriteStrategy(
                        newTextFileSinkConfig(
                                PROJECTION_ROW_TYPE, Collections.singletonList("name")));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "seatunnel"});
        row.setRowKind(RowKind.UPDATE_AFTER);
        row.setTableId("db.t1");

        SeaTunnelRow projected = writeStrategy.safeProjectedRow(row);

        Assertions.assertNotSame(row, projected);
        Assertions.assertEquals(1, projected.getArity());
        Assertions.assertEquals("seatunnel", projected.getField(0));
        Assertions.assertEquals(RowKind.UPDATE_AFTER, projected.getRowKind());
        Assertions.assertEquals("db.t1", projected.getTableId());
    }

    @Test
    void shouldSubstituteNullForColumnsBeyondTheRowArity() {
        SeaTunnelRowType threeColumns =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "email"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
                        });
        TestWriteStrategy writeStrategy =
                new TestWriteStrategy(newTextFileSinkConfig(threeColumns));

        // A row produced before the third column existed.
        SeaTunnelRow projected =
                writeStrategy.safeProjectedRow(new SeaTunnelRow(new Object[] {1, "seatunnel"}));

        Assertions.assertEquals(3, projected.getArity());
        Assertions.assertEquals(1, projected.getField(0));
        Assertions.assertEquals("seatunnel", projected.getField(1));
        Assertions.assertNull(projected.getField(2));
    }

    @Test
    void shouldCopyARowThatTheChangelogSerializerRetains() {
        // With merge_update_event the serializer keeps the UPDATE_BEFORE row until the paired
        // UPDATE_AFTER row, so the strategy must not retain the caller's row by reference.
        CanalJsonWriteStrategy merging =
                new CanalJsonWriteStrategy(newJsonFileSinkConfig(PROJECTION_ROW_TYPE, true));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "seatunnel"});

        SeaTunnelRow written = merging.safeProjectedRow(row);

        Assertions.assertNotSame(row, written);
        Assertions.assertEquals(1, written.getField(0));
        Assertions.assertEquals("seatunnel", written.getField(1));
        row.setField(1, "mutated");
        Assertions.assertEquals(
                "seatunnel",
                written.getField(1),
                "mutating the caller's row must not change the retained before-image");

        // Without the merge the serializer only reads the row during write, so the copy is not
        // needed and the fast path stays.
        CanalJsonWriteStrategy plain =
                new CanalJsonWriteStrategy(newJsonFileSinkConfig(PROJECTION_ROW_TYPE, false));
        Assertions.assertSame(row, plain.borrowProjectedRow(row));
        Assertions.assertNotSame(row, plain.safeProjectedRow(row));
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldEmitTheRetainedBeforeImageOfAPairedUpdate() throws IOException {
        // A paired update through the real writer: the caller reuses its row for the UPDATE_AFTER
        // event, so the committed before-image only stays correct when the projection copied it.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        FSDataOutputStream outputStream = new FSDataOutputStream(buffer, null);
        HadoopFileSystemProxy fs = Mockito.mock(HadoopFileSystemProxy.class);
        Mockito.when(fs.getOutputStream(Mockito.anyString())).thenReturn(outputStream);

        TestCanalJsonWriteStrategy writeStrategy =
                new TestCanalJsonWriteStrategy(newJsonFileSinkConfig(rowType, true));
        writeStrategy.setFileSystemProxy(fs);
        writeStrategy.setCatalogTable(CatalogTableUtil.getCatalogTable("test", rowType));
        writeStrategy.setTransactionContext(JOB_ID, UUID_PREFIX);
        writeStrategy.beginTransaction(1L);

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "before"});
        row.setRowKind(RowKind.UPDATE_BEFORE);
        writeStrategy.write(row);
        row.setField(1, "after");
        row.setRowKind(RowKind.UPDATE_AFTER);
        writeStrategy.write(row);
        writeStrategy.finishAndCloseFile();

        String output = buffer.toString(StandardCharsets.UTF_8);
        Assertions.assertFalse(output.trim().isEmpty(), "the paired update must be written");
        Map<String, Object> update = JsonUtils.toMap(JsonUtils.parseObject(output.trim()));
        Assertions.assertEquals("UPDATE", update.get("type"));
        List<Map<String, Object>> before = (List<Map<String, Object>>) update.get("old");
        List<Map<String, Object>> after = (List<Map<String, Object>>) update.get("data");
        Assertions.assertEquals(
                "before",
                before.get(0).get("name"),
                "the committed before-image must not follow the caller's reused row");
        Assertions.assertEquals("after", after.get(0).get("name"));
    }

    @Test
    void shouldWriteTheExactColumnsOfTheTextWriterForIdentityAndReorderedProjections()
            throws IOException {
        // The real text writer through its committed output: both projection routes must commit
        // the exact field order and values while the caller reuses its row instance.
        assertTextOutput(null, "1,seatunnel\n2,flink");
        assertTextOutput(Arrays.asList("name", "id"), "seatunnel,1\nflink,2");
    }

    @Test
    void shouldRouteAnInheritedWriteThroughTheOverriddenProjection() throws IOException {
        // An extension that overrides safeProjectedRow() and inherits the built-in write() method
        // must still see every row it writes: the borrowed fast path is reserved for the audited
        // built-in runtime class, so a subclass keeps the historical protected dispatch.
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        FSDataOutputStream outputStream = new FSDataOutputStream(buffer, null);
        HadoopFileSystemProxy fs = Mockito.mock(HadoopFileSystemProxy.class);
        Mockito.when(fs.getOutputStream(Mockito.anyString())).thenReturn(outputStream);

        NormalizingTextWriteStrategy writeStrategy =
                new NormalizingTextWriteStrategy(
                        newTextFileSinkConfig(PROJECTION_ROW_TYPE, null, ","));
        writeStrategy.setFileSystemProxy(fs);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", PROJECTION_ROW_TYPE));
        writeStrategy.setTransactionContext(JOB_ID, UUID_PREFIX);
        writeStrategy.beginTransaction(1L);

        writeStrategy.write(new SeaTunnelRow(new Object[] {1, "seatunnel"}));
        writeStrategy.finishAndCloseFile();

        Assertions.assertEquals(
                "1,SEATUNNEL",
                buffer.toString(StandardCharsets.UTF_8),
                "an inherited write method must still go through the overridden projection");
    }

    private void assertTextOutput(List<String> sinkColumns, String expected) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        FSDataOutputStream outputStream = new FSDataOutputStream(buffer, null);
        HadoopFileSystemProxy fs = Mockito.mock(HadoopFileSystemProxy.class);
        Mockito.when(fs.getOutputStream(Mockito.anyString())).thenReturn(outputStream);

        TestTextWriteStrategy writeStrategy =
                new TestTextWriteStrategy(
                        newTextFileSinkConfig(PROJECTION_ROW_TYPE, sinkColumns, ","));
        writeStrategy.setFileSystemProxy(fs);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", PROJECTION_ROW_TYPE));
        writeStrategy.setTransactionContext(JOB_ID, UUID_PREFIX);
        writeStrategy.beginTransaction(1L);

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "seatunnel"});
        writeStrategy.write(row);
        row.setField(0, 2);
        row.setField(1, "flink");
        writeStrategy.write(row);
        writeStrategy.finishAndCloseFile();

        Assertions.assertEquals(expected, buffer.toString(StandardCharsets.UTF_8));
    }

    @Test
    void shouldRebuildTheProjectionAfterASchemaChange() throws IOException {
        TestWriteStrategy writeStrategy = new TestWriteStrategy(newSchemaEvolutionFileSinkConfig());
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable(
                        "catalog", "db", "public", "t1", PROJECTION_ROW_TYPE));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "seatunnel"});
        // Derive and cache the projection for the two-column schema.
        Assertions.assertNotSame(row, writeStrategy.safeProjectedRow(row));

        writeStrategy.applySchemaChange(
                AlterTableAddColumnEvent.add(
                        TableIdentifier.of("catalog", "db", "public", "t1"),
                        PhysicalColumn.builder()
                                .name("email")
                                .dataType(BasicType.STRING_TYPE)
                                .nullable(true)
                                .build()));

        SeaTunnelRow projected = writeStrategy.safeProjectedRow(row);

        Assertions.assertEquals(3, projected.getArity());
        Assertions.assertEquals("seatunnel", projected.getField(1));
        Assertions.assertNull(
                projected.getField(2),
                "a row written before the ADD COLUMN must still get null for the new column");
    }

    private static TestWriteStrategy newTestWriteStrategy(HadoopFileSystemProxy fs) {
        TestWriteStrategy writeStrategy = new TestWriteStrategy(newFileSinkConfig());
        writeStrategy.setFileSystemProxy(fs);
        writeStrategy.setTransactionContext(JOB_ID, UUID_PREFIX);
        return writeStrategy;
    }

    private static FileSinkConfig newFileSinkConfig() {
        FileSinkConfig fileSinkConfig = Mockito.mock(FileSinkConfig.class);
        Mockito.when(fileSinkConfig.getSinkColumnsIndexInRow()).thenReturn(Collections.emptyList());
        Mockito.when(fileSinkConfig.getBatchSize()).thenReturn(1000);
        Mockito.when(fileSinkConfig.getCompressFormat()).thenReturn(CompressFormat.NONE);
        Mockito.when(fileSinkConfig.isSingleFileMode()).thenReturn(false);
        Mockito.when(fileSinkConfig.getTmpPath()).thenReturn(TMP_PATH);
        return fileSinkConfig;
    }

    private static SeaTunnelRowType newPartitionRowType() {
        return new SeaTunnelRowType(
                new String[] {"id", "c_null"},
                new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
    }

    private static FileSinkConfig newPartitionedFileSinkConfig(
            SeaTunnelRowType rowType, String partitionDirExpression) {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH);
        writeConfig.put("path", "/tmp/seatunnel-target");
        writeConfig.put("file_format_type", FileFormat.TEXT.name());
        writeConfig.put("partition_by", Collections.singletonList("c_null"));
        if (partitionDirExpression != null) {
            writeConfig.put("partition_dir_expression", partitionDirExpression);
        }
        return new FileSinkConfig(
                ReadonlyConfig.fromConfig(ConfigFactory.parseMap(writeConfig)), rowType);
    }

    private static FileSinkConfig newTextFileSinkConfig(SeaTunnelRowType rowType) {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH);
        writeConfig.put("path", "/tmp/seatunnel-target");
        writeConfig.put("file_format_type", FileFormat.TEXT.name());
        return new FileSinkConfig(
                ReadonlyConfig.fromConfig(ConfigFactory.parseMap(writeConfig)), rowType);
    }

    private static FileSinkConfig newTextFileSinkConfig(
            SeaTunnelRowType rowType, List<String> sinkColumns) {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH);
        writeConfig.put("path", "/tmp/seatunnel-target");
        writeConfig.put("file_format_type", FileFormat.TEXT.name());
        writeConfig.put("sink_columns", sinkColumns);
        return new FileSinkConfig(
                ReadonlyConfig.fromConfig(ConfigFactory.parseMap(writeConfig)), rowType);
    }

    private static FileSinkConfig newTextFileSinkConfig(
            SeaTunnelRowType rowType, List<String> sinkColumns, String fieldDelimiter) {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH);
        writeConfig.put("path", "/tmp/seatunnel-target");
        writeConfig.put("file_format_type", FileFormat.TEXT.name());
        writeConfig.put("field_delimiter", fieldDelimiter);
        if (sinkColumns != null) {
            writeConfig.put("sink_columns", sinkColumns);
        }
        return new FileSinkConfig(
                ReadonlyConfig.fromConfig(ConfigFactory.parseMap(writeConfig)), rowType);
    }

    private static FileSinkConfig newJsonFileSinkConfig(
            SeaTunnelRowType rowType, boolean mergeUpdateEvent) {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH);
        writeConfig.put("path", "/tmp/seatunnel-target");
        writeConfig.put("file_format_type", FileFormat.CANAL_JSON.name());
        writeConfig.put("merge_update_event", mergeUpdateEvent);
        return new FileSinkConfig(
                ReadonlyConfig.fromConfig(ConfigFactory.parseMap(writeConfig)), rowType);
    }

    private static FileSinkConfig newSchemaEvolutionFileSinkConfig() {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH);
        writeConfig.put("path", "/tmp/seatunnel-target");
        writeConfig.put("file_format_type", FileFormat.TEXT.name());
        writeConfig.put("schema_evolution_enabled", true);
        return new FileSinkConfig(
                ReadonlyConfig.fromConfig(ConfigFactory.parseMap(writeConfig)),
                PROJECTION_ROW_TYPE);
    }

    private static TransactionPath newTransactionPath() {
        String transactionDir =
                String.join(
                        File.separator,
                        TMP_PATH,
                        FileBaseSinkOptions.SEATUNNEL,
                        JOB_ID,
                        UUID_PREFIX,
                        TRANSACTION_ID);
        String uuidDir = new Path(transactionDir).getParent().toString();
        String jobDir = new Path(uuidDir).getParent().toString();
        return new TransactionPath(transactionDir, uuidDir, jobDir);
    }

    private static class TransactionPath {
        private final String transactionDir;
        private final String uuidDir;
        private final String jobDir;

        private TransactionPath(String transactionDir, String uuidDir, String jobDir) {
            this.transactionDir = transactionDir;
            this.uuidDir = uuidDir;
            this.jobDir = jobDir;
        }
    }

    private static class TestWriteStrategy extends AbstractWriteStrategy<Object> {

        private TestWriteStrategy(FileSinkConfig fileSinkConfig) {
            super(fileSinkConfig);
        }

        private void setFileSystemProxy(HadoopFileSystemProxy proxy) {
            this.hadoopFileSystemProxy = proxy;
        }

        private void setTransactionContext(String jobId, String uuidPrefix) {
            this.jobId = jobId;
            this.uuidPrefix = uuidPrefix;
        }

        @Override
        public Object getOrCreateOutputStream(String path) {
            return new Object();
        }

        @Override
        public void finishAndCloseFile() {}
    }

    private static class TestCanalJsonWriteStrategy extends CanalJsonWriteStrategy {

        private TestCanalJsonWriteStrategy(FileSinkConfig fileSinkConfig) {
            super(fileSinkConfig);
        }

        private void setFileSystemProxy(HadoopFileSystemProxy proxy) {
            this.hadoopFileSystemProxy = proxy;
        }

        private void setTransactionContext(String jobId, String uuidPrefix) {
            this.jobId = jobId;
            this.uuidPrefix = uuidPrefix;
        }
    }

    private static class CustomPartitionDirStrategy extends TestWriteStrategy {

        private CustomPartitionDirStrategy(FileSinkConfig fileSinkConfig) {
            super(fileSinkConfig);
        }

        @Override
        public LinkedHashMap<String, List<String>> generatorPartitionDir(SeaTunnelRow row) {
            LinkedHashMap<String, List<String>> directories = new LinkedHashMap<>(1);
            directories.put("custom", Collections.emptyList());
            return directories;
        }
    }

    private static class TestTextWriteStrategy extends TextWriteStrategy {

        private TestTextWriteStrategy(FileSinkConfig fileSinkConfig) {
            super(fileSinkConfig);
        }

        private void setFileSystemProxy(HadoopFileSystemProxy proxy) {
            this.hadoopFileSystemProxy = proxy;
        }

        private void setTransactionContext(String jobId, String uuidPrefix) {
            this.jobId = jobId;
            this.uuidPrefix = uuidPrefix;
        }
    }

    private static class RetainingTextWriteStrategy extends TextWriteStrategy {

        private final List<SeaTunnelRow> retained = new ArrayList<>();

        private RetainingTextWriteStrategy(FileSinkConfig fileSinkConfig) {
            super(fileSinkConfig);
        }

        @Override
        public synchronized void write(SeaTunnelRow seaTunnelRow) {
            // An extension that writes on its own and keeps the projected row: it must own it.
            retained.add(safeProjectedRow(seaTunnelRow));
        }
    }

    private static class NormalizingTextWriteStrategy extends TextWriteStrategy {

        private NormalizingTextWriteStrategy(FileSinkConfig fileSinkConfig) {
            super(fileSinkConfig);
        }

        private void setFileSystemProxy(HadoopFileSystemProxy proxy) {
            this.hadoopFileSystemProxy = proxy;
        }

        private void setTransactionContext(String jobId, String uuidPrefix) {
            this.jobId = jobId;
            this.uuidPrefix = uuidPrefix;
        }

        @Override
        protected SeaTunnelRow safeProjectedRow(SeaTunnelRow row) {
            // An extension that normalizes every written row through the protected hook while it
            // inherits the built-in write method.
            SeaTunnelRow projected = super.safeProjectedRow(row);
            for (int i = 0; i < projected.getArity(); i++) {
                Object field = projected.getField(i);
                if (field instanceof String) {
                    projected.setField(i, ((String) field).toUpperCase(Locale.ROOT));
                }
            }
            return projected;
        }
    }

    private static class BlockingOutputStream extends OutputStream {
        private final CountDownLatch writeStarted = new CountDownLatch(1);
        private final CountDownLatch releaseWrite = new CountDownLatch(1);
        private final CountDownLatch closeCalled = new CountDownLatch(1);
        private final AtomicBoolean closed = new AtomicBoolean(false);

        @Override
        public void write(int b) throws IOException {
            blockWrite();
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            blockWrite();
        }

        private void blockWrite() throws IOException {
            writeStarted.countDown();
            try {
                releaseWrite.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
            if (closed.get()) {
                throw new IOException("stream was closed");
            }
        }

        @Override
        public void close() {
            closed.set(true);
            closeCalled.countDown();
        }
    }
}
