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

package org.apache.seatunnel.translation.spark.sink.writer;

import org.apache.seatunnel.api.sink.DefaultSinkWriterContext;
import org.apache.seatunnel.api.sink.DirtyDataAwareSinkWriter;
import org.apache.seatunnel.api.sink.DirtyDataValidator;
import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.ValidatingDirtyRecordCollector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.translation.spark.execution.MultiTableManager;
import org.apache.seatunnel.translation.spark.serialization.InternalRowConverter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

public class SparkSinkTest {

    @Test
    public void testSparkDataWriterAbortReleasesDirtyCollectorOnce() throws Exception {
        AtomicInteger collectorCloseCount = new AtomicInteger();
        AtomicInteger validatorCloseCount = new AtomicInteger();
        DirtyRecordCollector collector =
                new DirtyRecordCollector() {
                    @Override
                    public void collect(
                            int subTaskIndex,
                            Object dirtyRecord,
                            Throwable exception,
                            String errorMessage,
                            CatalogTable catalogTable) {}

                    @Override
                    public void close() {
                        collectorCloseCount.incrementAndGet();
                    }
                };
        DirtyDataValidator validator =
                new DirtyDataValidator() {
                    @Override
                    public ValidationResult validate(
                            SeaTunnelRow record, CatalogTable catalogTable) {
                        return ValidationResult.clean();
                    }

                    @Override
                    public void close() {
                        validatorCloseCount.incrementAndGet();
                    }
                };
        SinkWriter.Context context =
                new DefaultSinkWriterContext(
                        0,
                        1,
                        event -> {},
                        new ValidatingDirtyRecordCollector(collector, validator));
        CatalogTable table = singleIntTable();
        AtomicInteger delegateAbortCount = new AtomicInteger();
        AtomicInteger delegateCloseCount = new AtomicInteger();
        SinkWriter<SeaTunnelRow, Void, Void> delegate =
                new NoOpSinkWriter() {
                    @Override
                    public void abortPrepare() {
                        delegateAbortCount.incrementAndGet();
                    }

                    @Override
                    public void close() {
                        delegateCloseCount.incrementAndGet();
                    }
                };
        SinkWriter<SeaTunnelRow, Void, Void> wrapped =
                DirtyDataAwareSinkWriter.wrap(
                        delegate, context.getDirtyRecordCollector(), 0, table, context);
        SparkDataWriter<Void, Void> dataWriter =
                new SparkDataWriter<>(
                        wrapped,
                        null,
                        new MultiTableManager(new CatalogTable[] {table}),
                        1L,
                        context);

        dataWriter.abort();
        Assertions.assertEquals(1, delegateAbortCount.get());
        Assertions.assertEquals(0, delegateCloseCount.get());
        Assertions.assertEquals(1, collectorCloseCount.get());
        Assertions.assertEquals(1, validatorCloseCount.get());

        dataWriter.abort();
        Assertions.assertEquals(2, delegateAbortCount.get());
        Assertions.assertEquals(0, delegateCloseCount.get());
        Assertions.assertEquals(1, collectorCloseCount.get());
        Assertions.assertEquals(1, validatorCloseCount.get());
    }

    @Test
    public void testSparkDataWriterFactoryClosesPolicyWhenCreationFails() {
        CatalogTable table = singleIntTable();
        AtomicInteger createFailureCollectorClosed = new AtomicInteger();
        DirtyRecordCollector createFailureCollector =
                new DirtyRecordCollector() {
                    @Override
                    public void collect(
                            int subTaskIndex,
                            Object dirtyRecord,
                            Throwable exception,
                            String errorMessage,
                            CatalogTable catalogTable) {}

                    @Override
                    public void close() {
                        createFailureCollectorClosed.incrementAndGet();
                    }
                };
        SeaTunnelSink<SeaTunnelRow, Void, Void, Void> failingWriterSink =
                new SeaTunnelSink<SeaTunnelRow, Void, Void, Void>() {
                    @Override
                    public String getPluginName() {
                        return "FailingWriterSink";
                    }

                    @Override
                    public SinkWriter<SeaTunnelRow, Void, Void> createWriter(
                            SinkWriter.Context context) throws IOException {
                        throw new IOException("writer-init-failed");
                    }
                };
        SparkDataWriterFactory<Void, Void> failingWriterFactory =
                new SparkDataWriterFactory<>(
                        failingWriterSink,
                        new CatalogTable[] {table},
                        "job-1",
                        1,
                        createFailureCollector);
        Assertions.assertThrows(
                RuntimeException.class, () -> failingWriterFactory.createDataWriter(0, 0L, 1L));
        Assertions.assertEquals(1, createFailureCollectorClosed.get());

        AtomicInteger committerFailureCollectorClosed = new AtomicInteger();
        AtomicInteger committerFailureWriterClosed = new AtomicInteger();
        DirtyRecordCollector committerFailureCollector =
                new DirtyRecordCollector() {
                    @Override
                    public void collect(
                            int subTaskIndex,
                            Object dirtyRecord,
                            Throwable exception,
                            String errorMessage,
                            CatalogTable catalogTable) {}

                    @Override
                    public void close() {
                        committerFailureCollectorClosed.incrementAndGet();
                    }
                };
        SeaTunnelSink<SeaTunnelRow, Void, Void, Void> failingCommitterSink =
                new SeaTunnelSink<SeaTunnelRow, Void, Void, Void>() {
                    @Override
                    public String getPluginName() {
                        return "FailingCommitterSink";
                    }

                    @Override
                    public SinkWriter<SeaTunnelRow, Void, Void> createWriter(
                            SinkWriter.Context context) {
                        return new NoOpSinkWriter() {
                            @Override
                            public void close() {
                                committerFailureWriterClosed.incrementAndGet();
                            }
                        };
                    }

                    @Override
                    public Optional<SinkCommitter<Void>> createCommitter() throws IOException {
                        throw new IOException("committer-init-failed");
                    }
                };
        SparkDataWriterFactory<Void, Void> failingCommitterFactory =
                new SparkDataWriterFactory<>(
                        failingCommitterSink,
                        new CatalogTable[] {table},
                        "job-2",
                        1,
                        committerFailureCollector);
        Assertions.assertThrows(
                RuntimeException.class, () -> failingCommitterFactory.createDataWriter(0, 0L, 1L));
        Assertions.assertEquals(1, committerFailureWriterClosed.get());
        Assertions.assertEquals(1, committerFailureCollectorClosed.get());
    }

    @Test
    public void testFailedAttemptDoesNotFlushPendingRows() throws Exception {
        CatalogTable table = singleIntTable();
        List<SeaTunnelRow> pending = new ArrayList<>();
        List<SeaTunnelRow> flushed = new ArrayList<>();
        SinkWriter<SeaTunnelRow, Void, Void> sink =
                new NoOpSinkWriter() {
                    @Override
                    public void write(SeaTunnelRow row) {
                        if (!pending.isEmpty()) {
                            throw new IllegalStateException("second write failed");
                        }
                        pending.add(row);
                    }

                    @Override
                    public Optional<Void> prepareCommit() {
                        flushed.addAll(pending);
                        return Optional.empty();
                    }

                    @Override
                    public void close() {
                        // Like non-2PC Doris, closing this sink publishes buffered rows.
                        flushed.addAll(pending);
                    }
                };
        SparkDataWriter<Void, Void> dataWriter =
                new SparkDataWriter<>(
                        sink,
                        null,
                        new MultiTableManager(new CatalogTable[] {table}),
                        1L,
                        new DefaultSinkWriterContext(0, 1, event -> {}));
        InternalRowConverter converter = new InternalRowConverter(table.getSeaTunnelRowType());
        SeaTunnelRow first = new SeaTunnelRow(new Object[] {1});
        dataWriter.write(converter.convert(first));
        Assertions.assertThrows(
                IllegalStateException.class,
                () -> dataWriter.write(converter.convert(new SeaTunnelRow(new Object[] {2}))));
        Assertions.assertEquals(Collections.singletonList(first), pending);

        dataWriter.abort();
        Assertions.assertTrue(flushed.isEmpty(), "Failed task wrote pending rows");
    }

    @Test
    public void testSparkDataWriterAbortPreservesPrimaryFailureAndClearsPendingCommit() {
        CatalogTable table = singleIntTable();
        SinkWriter.Context context = new DefaultSinkWriterContext(0, 1, event -> {});
        List<List<String>> abortedCommitInfos = new ArrayList<>();
        SinkWriter<SeaTunnelRow, String, Void> writer =
                new SinkWriter<SeaTunnelRow, String, Void>() {
                    @Override
                    public void write(SeaTunnelRow element) {}

                    @Override
                    public Optional<String> prepareCommit() {
                        return Optional.of("commit-1");
                    }

                    @Override
                    public void abortPrepare() {
                        throw new IllegalStateException("writer-abort-failed");
                    }

                    @Override
                    public void close() {}
                };
        SinkCommitter<String> committer =
                new SinkCommitter<String>() {
                    @Override
                    public List<String> commit(List<String> commitInfos) throws IOException {
                        throw new IOException("commit-failed");
                    }

                    @Override
                    public void abort(List<String> commitInfos) throws IOException {
                        abortedCommitInfos.add(commitInfos);
                        throw new IOException("committer-abort-failed");
                    }
                };
        SparkDataWriter<String, Void> dataWriter =
                new SparkDataWriter<>(
                        writer,
                        committer,
                        new MultiTableManager(new CatalogTable[] {table}),
                        1L,
                        context);

        Assertions.assertThrows(IOException.class, dataWriter::commit);

        IllegalStateException abortFailure =
                Assertions.assertThrows(IllegalStateException.class, dataWriter::abort);
        Assertions.assertEquals("writer-abort-failed", abortFailure.getMessage());
        Assertions.assertEquals(1, abortFailure.getSuppressed().length);
        Assertions.assertInstanceOf(IOException.class, abortFailure.getSuppressed()[0]);
        Assertions.assertEquals(
                "committer-abort-failed", abortFailure.getSuppressed()[0].getMessage());
        Assertions.assertEquals(Collections.singletonList("commit-1"), abortedCommitInfos.get(0));

        Assertions.assertThrows(IllegalStateException.class, dataWriter::abort);
        Assertions.assertEquals(Collections.emptyList(), abortedCommitInfos.get(1));
    }

    private static CatalogTable singleIntTable() {
        return CatalogTableUtil.getCatalogTable(
                "test",
                "test",
                "test",
                "test",
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE}));
    }

    private static class NoOpSinkWriter implements SinkWriter<SeaTunnelRow, Void, Void> {

        @Override
        public void write(SeaTunnelRow element) {}

        @Override
        public Optional<Void> prepareCommit() {
            return Optional.empty();
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {}
    }
}
