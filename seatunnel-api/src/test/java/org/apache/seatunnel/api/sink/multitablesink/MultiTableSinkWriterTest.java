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

package org.apache.seatunnel.api.sink.multitablesink;

import org.apache.seatunnel.api.common.error.RowErrorHandlingFatalException;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.common.multitable.MultiTableFailedTable;
import org.apache.seatunnel.api.common.multitable.MultiTableFailureHelper;
import org.apache.seatunnel.api.common.multitable.MultiTableFailurePhase;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.DefaultEventProcessor;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.options.MultiTableCommonOptions;
import org.apache.seatunnel.api.options.MultiTableFailurePolicy;
import org.apache.seatunnel.api.options.SinkConnectorCommonOptions;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.sink.MultiTableResourceManager;
import org.apache.seatunnel.api.sink.MultiTableSinkReplicaMode;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.factory.MultiTableFactoryContext;
import org.apache.seatunnel.api.table.schema.SchemaChangePolicy;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import lombok.AllArgsConstructor;
import lombok.Data;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;

import static org.awaitility.Awaitility.await;

public class MultiTableSinkWriterTest {

    @Test
    public void testPrepareCommitState() throws IOException {
        int threads = 50;
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        for (int i = 0; i < threads; i++) {
            sinkWriters.put(
                    SinkIdentifier.of(TablePath.DEFAULT.toString(), i), new TestSinkWriter());
            sinkWritersContext.put(
                    SinkIdentifier.of(TablePath.DEFAULT.toString(), i),
                    new TestSinkWriterContext());
        }
        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(sinkWriters, threads, sinkWritersContext);
        DefaultSerializer<Serializable> defaultSerializer = new DefaultSerializer<>();

        for (int i = 0; i < 100; i++) {
            byte[] bytes = defaultSerializer.serialize(multiTableSinkWriter.prepareCommit(i).get());
            defaultSerializer.deserialize(bytes);
        }
    }

    @Test
    public void testContinueOtherTablesKeepsHealthyTableRunning() throws IOException {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter failedWriter = new RecordingSinkWriter(true);
        RecordingSinkWriter healthyWriter = new RecordingSinkWriter(false);
        SinkIdentifier failedIdentifier = SinkIdentifier.of("test.failed", 0);
        SinkIdentifier healthyIdentifier = SinkIdentifier.of("test.healthy", 1);
        sinkWriters.put(failedIdentifier, failedWriter);
        sinkWriters.put(healthyIdentifier, healthyWriter);
        sinkWritersContext.put(failedIdentifier, new TestSinkWriterContext());
        sinkWritersContext.put(healthyIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        2,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH);

        multiTableSinkWriter.write(buildRow("test.failed", 0));
        multiTableSinkWriter.write(buildRow("test.healthy", 1));

        Optional<MultiTableCommitInfo> commitInfo = multiTableSinkWriter.prepareCommit(1L);
        Assertions.assertTrue(commitInfo.isPresent());
        Assertions.assertEquals(1, commitInfo.get().getCommitInfo().size());
        Assertions.assertTrue(
                commitInfo.get().getCommitInfo().keySet().stream()
                        .allMatch(
                                identifier ->
                                        "test.healthy".equals(identifier.getTableIdentifier())));
        Assertions.assertEquals(1, healthyWriter.getWriteCount());
        Assertions.assertEquals(1, failedWriter.getWriteCount());

        IOException closeException =
                Assertions.assertThrows(IOException.class, multiTableSinkWriter::close);
        Assertions.assertTrue(closeException.getMessage().contains("test.failed"));
    }

    @Test
    public void testInitialFailedTableIsSkippedAndReported() throws IOException {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter skippedWriter = new RecordingSinkWriter(false);
        RecordingSinkWriter healthyWriter = new RecordingSinkWriter(false);
        SinkIdentifier skippedIdentifier = SinkIdentifier.of("test.skipped", 0);
        SinkIdentifier healthyIdentifier = SinkIdentifier.of("test.healthy", 1);
        sinkWriters.put(skippedIdentifier, skippedWriter);
        sinkWriters.put(healthyIdentifier, healthyWriter);
        sinkWritersContext.put(skippedIdentifier, new TestSinkWriterContext());
        sinkWritersContext.put(healthyIdentifier, new TestSinkWriterContext());

        MultiTableFailedTable initialFailedTable =
                MultiTableFailureHelper.buildFailedTable(
                        "test.skipped",
                        MultiTableFailurePhase.SINK_INIT,
                        "console",
                        new RuntimeException("startup failure"));
        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        2,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH,
                        Collections.singletonList(initialFailedTable));

        multiTableSinkWriter.write(buildRow("test.skipped", 0));
        multiTableSinkWriter.write(buildRow("test.healthy", 1));

        Optional<MultiTableCommitInfo> commitInfo = multiTableSinkWriter.prepareCommit(1L);
        Assertions.assertTrue(commitInfo.isPresent());
        Assertions.assertEquals(1, commitInfo.get().getCommitInfo().size());
        Assertions.assertEquals(0, skippedWriter.getWriteCount());
        Assertions.assertEquals(1, healthyWriter.getWriteCount());

        IOException closeException =
                Assertions.assertThrows(IOException.class, multiTableSinkWriter::close);
        Assertions.assertTrue(closeException.getMessage().contains("test.skipped"));
        Assertions.assertTrue(closeException.getMessage().contains("startup failure"));
    }

    @Test
    public void testRuntimeWriteRetriesFailedTableBeforeIsolation() throws IOException {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter failedThenRecoveredWriter = new RetryableWriteSinkWriter(2);
        RecordingSinkWriter healthyWriter = new RecordingSinkWriter(false);
        SinkIdentifier failedIdentifier = SinkIdentifier.of("test.failed", 0);
        SinkIdentifier healthyIdentifier = SinkIdentifier.of("test.healthy", 1);
        sinkWriters.put(failedIdentifier, failedThenRecoveredWriter);
        sinkWriters.put(healthyIdentifier, healthyWriter);
        sinkWritersContext.put(failedIdentifier, new TestSinkWriterContext());
        sinkWritersContext.put(healthyIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        2,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH,
                        2,
                        0);

        multiTableSinkWriter.write(buildRow("test.failed", 0));
        multiTableSinkWriter.write(buildRow("test.healthy", 1));

        Optional<MultiTableCommitInfo> commitInfo = multiTableSinkWriter.prepareCommit(1L);
        Assertions.assertTrue(commitInfo.isPresent());
        Assertions.assertEquals(2, commitInfo.get().getCommitInfo().size());
        Assertions.assertEquals(3, failedThenRecoveredWriter.getWriteCount());
        Assertions.assertEquals(1, healthyWriter.getWriteCount());
        Assertions.assertDoesNotThrow(multiTableSinkWriter::close);
    }

    @Test
    public void testRuntimeWriteIsolatesFailedTableAfterRetryExhausted() throws Exception {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter failedWriter = new RecordingSinkWriter(true);
        RecordingSinkWriter healthyWriter = new RecordingSinkWriter(false);
        SinkIdentifier failedIdentifier = SinkIdentifier.of("test.failed", 0);
        SinkIdentifier healthyIdentifier = SinkIdentifier.of("test.healthy", 1);
        sinkWriters.put(failedIdentifier, failedWriter);
        sinkWriters.put(healthyIdentifier, healthyWriter);
        sinkWritersContext.put(failedIdentifier, new TestSinkWriterContext());
        sinkWritersContext.put(healthyIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        2,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH,
                        2,
                        0);

        multiTableSinkWriter.write(buildRow("test.failed", 0));
        multiTableSinkWriter.write(buildRow("test.healthy", 1));

        Optional<MultiTableCommitInfo> commitInfo = multiTableSinkWriter.prepareCommit(1L);
        Assertions.assertTrue(commitInfo.isPresent());
        Assertions.assertEquals(1, commitInfo.get().getCommitInfo().size());
        Assertions.assertEquals(3, failedWriter.getWriteCount());
        Assertions.assertEquals(1, healthyWriter.getWriteCount());
        // Removing the failed table's writers clears it from both routing caches.
        Set<String> healthyOnly = Collections.singleton("test.healthy");
        Assertions.assertEquals(healthyOnly, cachedTables(multiTableSinkWriter, "sinkPrimaryKeys"));
        Assertions.assertEquals(
                healthyOnly, cachedTables(multiTableSinkWriter, "sinkReplicaModes"));

        IOException closeException =
                Assertions.assertThrows(IOException.class, multiTableSinkWriter::close);
        Assertions.assertTrue(closeException.getMessage().contains("test.failed"));
        Assertions.assertTrue(
                MultiTableFailureHelper.isIsolatedFailure(closeException.getMessage()));
    }

    @Test
    public void testRuntimeWriteIsolationIgnoresQuarantinedWriterCloseFailure() throws IOException {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        CloseFailingSinkWriter failedWriter = new CloseFailingSinkWriter(true);
        RecordingSinkWriter healthyWriter = new RecordingSinkWriter(false);
        SinkIdentifier failedIdentifier = SinkIdentifier.of("test.failed", 0);
        SinkIdentifier healthyIdentifier = SinkIdentifier.of("test.healthy", 1);
        sinkWriters.put(failedIdentifier, failedWriter);
        sinkWriters.put(healthyIdentifier, healthyWriter);
        sinkWritersContext.put(failedIdentifier, new TestSinkWriterContext());
        sinkWritersContext.put(healthyIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        2,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH,
                        0,
                        0);

        multiTableSinkWriter.write(buildRow("test.failed", 0));
        multiTableSinkWriter.write(buildRow("test.healthy", 1));

        Optional<MultiTableCommitInfo> commitInfo = multiTableSinkWriter.prepareCommit(1L);

        Assertions.assertTrue(commitInfo.isPresent());
        Assertions.assertEquals(1, commitInfo.get().getCommitInfo().size());
        Assertions.assertEquals(1, healthyWriter.getWriteCount());
        IOException closeException =
                Assertions.assertThrows(IOException.class, multiTableSinkWriter::close);
        Assertions.assertTrue(closeException.getMessage().contains("test.failed"));
        Assertions.assertTrue(
                MultiTableFailureHelper.isIsolatedFailure(closeException.getMessage()));
    }

    @Test
    public void testRestoreWriterSkipsRuntimeFailedTablesFromCheckpointState() throws IOException {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter failedWriter = new RecordingSinkWriter(true);
        RecordingSinkWriter healthyWriter = new RecordingSinkWriter(false);
        SinkIdentifier failedIdentifier = SinkIdentifier.of("test.failed", 0);
        SinkIdentifier healthyIdentifier = SinkIdentifier.of("test.healthy", 1);
        sinkWriters.put(failedIdentifier, failedWriter);
        sinkWriters.put(healthyIdentifier, healthyWriter);
        sinkWritersContext.put(failedIdentifier, new TestSinkWriterContext());
        sinkWritersContext.put(healthyIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        2,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH,
                        0,
                        0);

        multiTableSinkWriter.write(buildRow("test.failed", 0));
        multiTableSinkWriter.write(buildRow("test.healthy", 1));

        List<MultiTableState> states = multiTableSinkWriter.snapshotState(1L);

        Assertions.assertEquals(1, states.size());
        Assertions.assertEquals(1, states.get(0).getFailedTables().size());
        Assertions.assertEquals(
                "test.failed", states.get(0).getFailedTables().get(0).getTablePath());
        Assertions.assertEquals(1, failedWriter.getWriteCount());
        Assertions.assertEquals(1, healthyWriter.getWriteCount());
        IOException closeException =
                Assertions.assertThrows(IOException.class, multiTableSinkWriter::close);
        Assertions.assertTrue(closeException.getMessage().contains("test.failed"));

        RecordingSinkWriter restoredFailedWriter = new RecordingSinkWriter(false);
        RecordingSinkWriter restoredHealthyWriter = new RecordingSinkWriter(false);
        Map<TablePath, SeaTunnelSink> restoredSinks = new HashMap<>();
        restoredSinks.put(TablePath.of("test.failed"), new TestSeaTunnelSink(restoredFailedWriter));
        restoredSinks.put(
                TablePath.of("test.healthy"), new TestSeaTunnelSink(restoredHealthyWriter));
        Map<String, Object> options = new HashMap<>();
        options.put(SinkConnectorCommonOptions.MULTI_TABLE_SINK_REPLICA.key(), 1);
        options.put(
                MultiTableCommonOptions.MULTI_TABLE_FAILURE_POLICY.key(),
                MultiTableFailurePolicy.CONTINUE_OTHER_TABLES.name());
        options.put(EnvCommonOptions.JOB_RETRY_TIMES.key(), 0);
        options.put(EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS.key(), 0);
        MultiTableSink multiTableSink =
                new MultiTableSink(
                        new MultiTableFactoryContext(
                                ReadonlyConfig.fromMap(options),
                                Thread.currentThread().getContextClassLoader(),
                                restoredSinks));
        SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> restoredWriter =
                multiTableSink.restoreWriter(new TestSinkWriterContext(), states);

        restoredWriter.write(buildRow("test.failed", 2));
        restoredWriter.write(buildRow("test.healthy", 3));
        Optional<MultiTableCommitInfo> commitInfo = restoredWriter.prepareCommit(2L);

        Assertions.assertTrue(commitInfo.isPresent());
        Assertions.assertEquals(1, commitInfo.get().getCommitInfo().size());
        Assertions.assertTrue(
                commitInfo.get().getCommitInfo().keySet().stream()
                        .allMatch(
                                identifier ->
                                        "test.healthy".equals(identifier.getTableIdentifier())));
        Assertions.assertEquals(0, restoredFailedWriter.getWriteCount());
        Assertions.assertEquals(1, restoredHealthyWriter.getWriteCount());
        IOException restoredCloseException =
                Assertions.assertThrows(IOException.class, restoredWriter::close);
        Assertions.assertTrue(restoredCloseException.getMessage().contains("test.failed"));
    }

    @Test
    public void testRestoreWriterDoesNotRestorePreviouslyFailedTable() throws IOException {
        MultiTableFailedTable failedTable =
                MultiTableFailureHelper.buildFailedTable(
                        "test.failed",
                        MultiTableFailurePhase.RUNTIME_WRITE,
                        "test",
                        new RuntimeException("restore should skip"));
        MultiTableState state =
                new MultiTableState(new HashMap<>(), Collections.singletonList(failedTable));
        RecordingSinkWriter healthyWriter = new RecordingSinkWriter(false);
        Map<TablePath, SeaTunnelSink> restoredSinks = new HashMap<>();
        restoredSinks.put(TablePath.of("test.failed"), new ThrowingRestoreSink());
        restoredSinks.put(TablePath.of("test.healthy"), new TestSeaTunnelSink(healthyWriter));
        Map<String, Object> options = new HashMap<>();
        options.put(SinkConnectorCommonOptions.MULTI_TABLE_SINK_REPLICA.key(), 1);
        options.put(
                MultiTableCommonOptions.MULTI_TABLE_FAILURE_POLICY.key(),
                MultiTableFailurePolicy.CONTINUE_OTHER_TABLES.name());
        options.put(EnvCommonOptions.JOB_RETRY_TIMES.key(), 0);
        options.put(EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS.key(), 0);
        MultiTableSink multiTableSink =
                new MultiTableSink(
                        new MultiTableFactoryContext(
                                ReadonlyConfig.fromMap(options),
                                Thread.currentThread().getContextClassLoader(),
                                restoredSinks));

        SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> restoredWriter =
                multiTableSink.restoreWriter(
                        new TestSinkWriterContext(), Collections.singletonList(state));
        restoredWriter.write(buildRow("test.healthy", 1));

        Optional<MultiTableCommitInfo> commitInfo = restoredWriter.prepareCommit(1L);

        Assertions.assertTrue(commitInfo.isPresent());
        Assertions.assertEquals(1, healthyWriter.getWriteCount());
        IOException closeException =
                Assertions.assertThrows(IOException.class, restoredWriter::close);
        Assertions.assertTrue(closeException.getMessage().contains("test.failed"));
    }

    @Test
    public void testRuntimeWriteZeroRetryKeepsImmediateIsolation() throws IOException {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter failedWriter = new RecordingSinkWriter(true);
        SinkIdentifier failedIdentifier = SinkIdentifier.of("test.failed", 0);
        sinkWriters.put(failedIdentifier, failedWriter);
        sinkWritersContext.put(failedIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        1,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH,
                        0,
                        0);

        multiTableSinkWriter.write(buildRow("test.failed", 0));

        IOException prepareCommitException =
                Assertions.assertThrows(
                        IOException.class, () -> multiTableSinkWriter.prepareCommit(1L));
        Assertions.assertTrue(
                MultiTableFailureHelper.isIsolatedFailure(prepareCommitException.getMessage()));
        Assertions.assertEquals(1, failedWriter.getWriteCount());
        IOException closeException =
                Assertions.assertThrows(IOException.class, multiTableSinkWriter::close);
        Assertions.assertTrue(
                MultiTableFailureHelper.isIsolatedFailure(closeException.getMessage()));
    }

    @Test
    public void testFailFastDoesNotUseTableRetry() throws IOException {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter failedWriter = new RecordingSinkWriter(true);
        SinkIdentifier failedIdentifier = SinkIdentifier.of("test.failed", 0);
        sinkWriters.put(failedIdentifier, failedWriter);
        sinkWritersContext.put(failedIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        1,
                        sinkWritersContext,
                        MultiTableFailurePolicy.FAIL_FAST,
                        JobMode.BATCH,
                        2,
                        0);

        multiTableSinkWriter.write(buildRow("test.failed", 0));

        Assertions.assertThrows(IOException.class, () -> multiTableSinkWriter.prepareCommit(1L));
        Assertions.assertEquals(1, failedWriter.getWriteCount());
        multiTableSinkWriter.close();
    }

    @Test
    public void testPrepareCommitRetriesBeforeIsolation() throws IOException {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        PrepareCommitRetrySinkWriter retryWriter = new PrepareCommitRetrySinkWriter(1);
        SinkIdentifier sinkIdentifier = SinkIdentifier.of("test.retry", 0);
        sinkWriters.put(sinkIdentifier, retryWriter);
        sinkWritersContext.put(sinkIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        1,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH,
                        1,
                        0);

        Optional<MultiTableCommitInfo> commitInfo = multiTableSinkWriter.prepareCommit(1L);

        Assertions.assertTrue(commitInfo.isPresent());
        Assertions.assertEquals(1, commitInfo.get().getCommitInfo().size());
        Assertions.assertEquals(2, retryWriter.getPrepareCommitCount());
        Assertions.assertDoesNotThrow(multiTableSinkWriter::close);
    }

    @Test
    public void testPrepareCommitIsolatesConcurrentFailures() {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        SinkIdentifier healthyIdentifier = SinkIdentifier.of("test.healthy", 2);
        sinkWriters.put(healthyIdentifier, new TestSinkWriter());
        sinkWritersContext.put(healthyIdentifier, new TestSinkWriterContext());

        CountDownLatch preparesStarted = new CountDownLatch(2);
        AtomicInteger failedPrepares = new AtomicInteger();
        for (int queueIndex = 0; queueIndex < 2; queueIndex++) {
            SinkIdentifier failedIdentifier =
                    SinkIdentifier.of("test.failed" + queueIndex, queueIndex);
            sinkWriters.put(
                    failedIdentifier,
                    new TestSinkWriter() {
                        @Override
                        public Optional<TestSinkState> prepareCommit(long checkpointId)
                                throws IOException {
                            preparesStarted.countDown();
                            try {
                                Assertions.assertTrue(preparesStarted.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException(e);
                            }
                            failedPrepares.incrementAndGet();
                            throw new IOException("intentional prepare failure");
                        }
                    });
            sinkWritersContext.put(failedIdentifier, new TestSinkWriterContext());
        }

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        2,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH);
        MultiTableCommitInfo commitInfo =
                Assertions.assertTimeoutPreemptively(
                        Duration.ofSeconds(10),
                        () -> multiTableSinkWriter.prepareCommit(1L).orElseThrow());
        Assertions.assertEquals(2, failedPrepares.get());
        Assertions.assertEquals(
                Collections.singleton(healthyIdentifier), commitInfo.getCommitInfo().keySet());

        IOException closeException =
                Assertions.assertThrows(IOException.class, multiTableSinkWriter::close);
        Assertions.assertTrue(closeException.getMessage().contains("test.failed0"));
        Assertions.assertTrue(closeException.getMessage().contains("test.failed1"));
        Assertions.assertTrue(closeException.getMessage().contains("phase=checkpoint"));
    }

    @Test
    public void testPrepareCommitFatalRowErrorHandlingFailureFailsFast() {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        FatalPrepareCommitSinkWriter fatalWriter = new FatalPrepareCommitSinkWriter();
        SinkIdentifier sinkIdentifier = SinkIdentifier.of("test.fatal", 0);
        sinkWriters.put(sinkIdentifier, fatalWriter);
        sinkWritersContext.put(sinkIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        1,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.STREAMING,
                        2,
                        0);

        RuntimeException exception =
                Assertions.assertThrows(
                        RuntimeException.class, () -> multiTableSinkWriter.prepareCommit(1L));

        Assertions.assertFalse(MultiTableFailureHelper.isIsolatedFailure(exception.getMessage()));
        Assertions.assertEquals(1, fatalWriter.getPrepareCommitCount());
    }

    @Test
    public void testSnapshotStateRetriesBeforeIsolation() throws IOException {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        SnapshotRetrySinkWriter retryWriter = new SnapshotRetrySinkWriter(1);
        SinkIdentifier sinkIdentifier = SinkIdentifier.of("test.retry", 0);
        sinkWriters.put(sinkIdentifier, retryWriter);
        sinkWritersContext.put(sinkIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        1,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH,
                        1,
                        0);

        List<MultiTableState> states = multiTableSinkWriter.snapshotState(1L);

        Assertions.assertEquals(1, states.size());
        Assertions.assertEquals(1, retryWriter.getSnapshotCount());
        Assertions.assertEquals(2, retryWriter.getSnapshotAttemptCount());
        Assertions.assertDoesNotThrow(multiTableSinkWriter::close);
    }

    @Test
    public void testSnapshotStateFatalRowErrorHandlingFailureFailsFast() {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        FatalSnapshotSinkWriter fatalWriter = new FatalSnapshotSinkWriter();
        SinkIdentifier sinkIdentifier = SinkIdentifier.of("test.fatal", 0);
        sinkWriters.put(sinkIdentifier, fatalWriter);
        sinkWritersContext.put(sinkIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        1,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.STREAMING,
                        2,
                        0);

        RuntimeException exception =
                Assertions.assertThrows(
                        RuntimeException.class, () -> multiTableSinkWriter.snapshotState(1L));

        Assertions.assertFalse(MultiTableFailureHelper.isIsolatedFailure(exception.getMessage()));
        Assertions.assertEquals(1, fatalWriter.getSnapshotAttemptCount());
    }

    @Test
    public void testAggregatedFlushIsolatesConcurrentFailuresAndFlushesHealthyTable() {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        Map<SinkIdentifier, SinkContextProxy> proxyContexts = new HashMap<>();
        SinkIdentifier healthyIdentifier = SinkIdentifier.of("test.healthy", 2);
        sinkWriters.put(healthyIdentifier, new TestSinkWriter());
        sinkWritersContext.put(healthyIdentifier, new TestSinkWriterContext());

        AtomicInteger failedFlushCount = new AtomicInteger();
        CountDownLatch failedFlushesStarted = new CountDownLatch(2);
        for (int queueIndex = 0; queueIndex < 2; queueIndex++) {
            SinkIdentifier failedIdentifier =
                    SinkIdentifier.of("test.failed" + queueIndex, queueIndex);
            sinkWriters.put(failedIdentifier, new TestSinkWriter());
            sinkWritersContext.put(failedIdentifier, new TestSinkWriterContext());
            SinkContextProxy failedProxy =
                    new SinkContextProxy(queueIndex, 2, new TestSinkWriterContext());
            failedProxy.registerFlushAction(
                    () -> {
                        failedFlushCount.incrementAndGet();
                        failedFlushesStarted.countDown();
                        Assertions.assertTrue(failedFlushesStarted.await(5, TimeUnit.SECONDS));
                        throw new IOException("intentional flush failure");
                    });
            proxyContexts.put(failedIdentifier, failedProxy);
        }
        AtomicInteger healthyFlushCount = new AtomicInteger();
        SinkContextProxy healthyProxy = new SinkContextProxy(2, 2, new TestSinkWriterContext());
        healthyProxy.registerFlushAction(healthyFlushCount::incrementAndGet);
        proxyContexts.put(healthyIdentifier, healthyProxy);

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        2,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH);

        Assertions.assertTimeoutPreemptively(
                Duration.ofSeconds(10), () -> multiTableSinkWriter.aggregatedFlush(proxyContexts));
        Assertions.assertEquals(2, failedFlushCount.get());
        Assertions.assertEquals(1, healthyFlushCount.get());

        Assertions.assertDoesNotThrow(() -> multiTableSinkWriter.aggregatedFlush(proxyContexts));
        Assertions.assertEquals(2, failedFlushCount.get());
        Assertions.assertEquals(2, healthyFlushCount.get());

        IOException closeException =
                Assertions.assertThrows(IOException.class, multiTableSinkWriter::close);
        Assertions.assertTrue(closeException.getMessage().contains("test.failed0"));
        Assertions.assertTrue(closeException.getMessage().contains("test.failed1"));
        Assertions.assertTrue(closeException.getMessage().contains("phase=timer_flush"));
    }

    @Test
    public void testAggregatedFlushReportsFailureAndClosesQueuesIndependently() throws Exception {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        Map<SinkIdentifier, SinkContextProxy> proxyContexts = new HashMap<>();
        SinkIdentifier failedIdentifier = SinkIdentifier.of("test.failed", 0);
        SinkIdentifier slowIdentifier = SinkIdentifier.of("test.slow", 1);
        SinkIdentifier siblingIdentifier = SinkIdentifier.of("test.sibling", 3);
        CountDownLatch failedWriterClosed = new CountDownLatch(1);
        AtomicBoolean slowFlushFinished = new AtomicBoolean();
        AtomicBoolean slowWriterClosed = new AtomicBoolean();
        sinkWriters.put(
                failedIdentifier,
                new TestSinkWriter() {
                    @Override
                    public void close() {
                        failedWriterClosed.countDown();
                    }
                });
        sinkWriters.put(
                slowIdentifier,
                new TestSinkWriter() {
                    @Override
                    public void close() {
                        Assertions.assertTrue(slowFlushFinished.get());
                        slowWriterClosed.set(true);
                    }
                });
        sinkWriters.put(siblingIdentifier, new TestSinkWriter());
        sinkWritersContext.put(slowIdentifier, new TestSinkWriterContext());
        sinkWritersContext.put(siblingIdentifier, new TestSinkWriterContext());
        sinkWritersContext.put(failedIdentifier, new TestSinkWriterContext());

        AtomicInteger slowQueueFlushCount = new AtomicInteger();
        CountDownLatch slowFlushStarted = new CountDownLatch(1);
        CompletableFuture<Void> releaseSlowFlush = new CompletableFuture<>();
        IOException expectedFailure = new IOException("intentional flush failure");
        SinkContextProxy slowProxy = new SinkContextProxy(1, 2, new TestSinkWriterContext());
        slowProxy.registerFlushAction(
                () -> {
                    // Block whichever child is visited first on this queue.
                    if (slowQueueFlushCount.incrementAndGet() == 1) {
                        slowFlushStarted.countDown();
                        releaseSlowFlush.join();
                        slowFlushFinished.set(true);
                    }
                });
        SinkContextProxy siblingProxy = new SinkContextProxy(3, 2, new TestSinkWriterContext());
        siblingProxy.registerFlushAction(slowProxy.getFlushAction());
        SinkContextProxy failedProxy = new SinkContextProxy(0, 2, new TestSinkWriterContext());
        failedProxy.registerFlushAction(
                () -> {
                    Assertions.assertTrue(slowFlushStarted.await(5, TimeUnit.SECONDS));
                    throw expectedFailure;
                });
        proxyContexts.put(slowIdentifier, slowProxy);
        proxyContexts.put(siblingIdentifier, siblingProxy);
        proxyContexts.put(failedIdentifier, failedProxy);

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(sinkWriters, 2, sinkWritersContext);
        FutureTask<Void> flush =
                new FutureTask<>(
                        () -> {
                            multiTableSinkWriter.aggregatedFlush(proxyContexts);
                            return null;
                        });
        Thread dispatcher = new Thread(flush);
        dispatcher.setDaemon(true);
        FutureTask<Void> close =
                new FutureTask<>(
                        () -> {
                            multiTableSinkWriter.close();
                            return null;
                        });
        Thread closer = new Thread(close);
        closer.setDaemon(true);
        try {
            multiTableSinkWriter.write(buildRow("test.failed", 0));
            dispatcher.start();
            ExecutionException error =
                    Assertions.assertThrows(
                            ExecutionException.class, () -> flush.get(5, TimeUnit.SECONDS));
            Assertions.assertSame(expectedFailure, error.getCause());

            closer.start();
            Assertions.assertTrue(failedWriterClosed.await(5, TimeUnit.SECONDS));
            Assertions.assertFalse(slowWriterClosed.get());
        } finally {
            releaseSlowFlush.complete(null);
            dispatcher.join(5000);
            if (closer.getState() == Thread.State.NEW) {
                closer.start();
            }
            close.get(5, TimeUnit.SECONDS);
        }
        Assertions.assertTrue(slowWriterClosed.get());
        Assertions.assertEquals(1, slowQueueFlushCount.get());
    }

    @Test
    public void testInterruptedAggregatedFlushDoesNotStartAnotherChildFlush() throws Exception {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        Map<SinkIdentifier, SinkContextProxy> proxyContexts = new HashMap<>();
        AtomicInteger startedFlushes = new AtomicInteger();
        CountDownLatch firstFlushStarted = new CountDownLatch(1);
        CompletableFuture<Void> releaseFirstFlush = new CompletableFuture<>();
        for (int index : new int[] {0, 2}) {
            SinkIdentifier identifier = SinkIdentifier.of("test.table" + index, index);
            SinkWriter.Context context = new TestSinkWriterContext();
            sinkWriters.put(identifier, new TestSinkWriter());
            sinkWritersContext.put(identifier, context);
            SinkContextProxy proxy = new SinkContextProxy(index, 2, context);
            proxy.registerFlushAction(
                    () -> {
                        if (startedFlushes.incrementAndGet() == 1) {
                            firstFlushStarted.countDown();
                            releaseFirstFlush.join();
                            // Simulate a connector that consumes the interrupt during I/O.
                            Thread.interrupted();
                        }
                    });
            proxyContexts.put(identifier, proxy);
        }

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(sinkWriters, 2, sinkWritersContext);
        AtomicBoolean dispatcherInterrupted = new AtomicBoolean();
        FutureTask<Void> flush =
                new FutureTask<>(
                        () -> {
                            try {
                                multiTableSinkWriter.aggregatedFlush(proxyContexts);
                                return null;
                            } finally {
                                dispatcherInterrupted.set(Thread.currentThread().isInterrupted());
                            }
                        });
        Thread dispatcher = new Thread(flush);
        dispatcher.setDaemon(true);
        dispatcher.start();
        try {
            Assertions.assertTrue(firstFlushStarted.await(5, TimeUnit.SECONDS));
            dispatcher.interrupt();
            ExecutionException error =
                    Assertions.assertThrows(
                            ExecutionException.class, () -> flush.get(5, TimeUnit.SECONDS));
            Assertions.assertTrue(error.getCause() instanceof InterruptedException);
            Assertions.assertTrue(dispatcherInterrupted.get());
        } finally {
            releaseFirstFlush.complete(null);
            dispatcher.join(5000);
            multiTableSinkWriter.close();
        }
        Assertions.assertEquals(1, startedFlushes.get());
    }

    @Test
    public void testAggregatedFlushFatalRowErrorHandlingFailureFailsFast() {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        Map<SinkIdentifier, SinkContextProxy> proxyContexts = new HashMap<>();
        SinkIdentifier sinkIdentifier = SinkIdentifier.of("test.fatal", 0);
        sinkWriters.put(sinkIdentifier, new TestSinkWriter());
        sinkWritersContext.put(sinkIdentifier, new TestSinkWriterContext());

        AtomicInteger flushCount = new AtomicInteger();
        SinkContextProxy fatalProxy = new SinkContextProxy(0, 1, new TestSinkWriterContext());
        fatalProxy.registerFlushAction(
                () -> {
                    flushCount.incrementAndGet();
                    throw new RowErrorHandlingFatalException(
                            "fatal collector failure",
                            new RuntimeException("fatal collector failure"));
                });
        proxyContexts.put(sinkIdentifier, fatalProxy);

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        sinkWriters,
                        1,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.STREAMING,
                        2,
                        0);

        RuntimeException exception =
                Assertions.assertThrows(
                        RuntimeException.class,
                        () -> multiTableSinkWriter.aggregatedFlush(proxyContexts));

        Assertions.assertFalse(MultiTableFailureHelper.isIsolatedFailure(exception.getMessage()));
        Assertions.assertEquals(1, flushCount.get());
    }

    @Test
    public void testIsolatedFailureMarkerRecognition() {
        String message =
                MultiTableFailureHelper.withIsolatedFailureMarker(
                        "Failed tables were isolated in multi-table sink.");

        Assertions.assertTrue(MultiTableFailureHelper.isIsolatedFailure(message));
        Assertions.assertFalse(MultiTableFailureHelper.isIsolatedFailure(null));
        Assertions.assertFalse(MultiTableFailureHelper.isIsolatedFailure("regular failure"));
    }

    @Test
    public void testSingleWriterFallbackAcceptsExplicitTableId() {
        Map<String, SinkWriter<SeaTunnelRow, ?, ?>> tableIdWriterMap = new HashMap<>();
        RecordingSinkWriter onlyWriter = new RecordingSinkWriter(false, true);
        BlockingQueue<MultiTableWriterRunnable.QueueElement> queue = new LinkedBlockingQueue<>(1);
        tableIdWriterMap.put("http", onlyWriter);
        queue.add(MultiTableWriterRunnable.rowRequest(buildRow("Optional[http]", 1)));

        MultiTableWriterRunnable runnable = new MultiTableWriterRunnable(tableIdWriterMap, queue);
        runnable.run();

        Assertions.assertTrue(runnable.getThrowable() instanceof InterruptedException);
        Assertions.assertEquals(1, onlyWriter.getWriteCount());
        Assertions.assertEquals("http", runnable.getCurrentTableId());
    }

    @Test
    public void testRunnableSelectsWriterUnderLock() {
        GuardedWriterMap tableIdWriterMap = new GuardedWriterMap();
        RecordingSinkWriter writer = new RecordingSinkWriter(false, true);
        BlockingQueue<MultiTableWriterRunnable.QueueElement> queue = new LinkedBlockingQueue<>(1);
        tableIdWriterMap.put("test.table", writer);
        queue.add(MultiTableWriterRunnable.rowRequest(buildRow("test.table", 1)));

        MultiTableWriterRunnable runnable = new MultiTableWriterRunnable(tableIdWriterMap, queue);
        tableIdWriterMap.setRequiredLock(runnable);
        runnable.run();

        Assertions.assertTrue(runnable.getThrowable() instanceof InterruptedException);
        Assertions.assertEquals(1, writer.getWriteCount());
    }

    @Test
    public void testRunnableDoesNotHoldLockWhileWaitingForRows() throws Exception {
        BlockingPollQueue queue = new BlockingPollQueue();
        Map<String, SinkWriter<SeaTunnelRow, ?, ?>> tableIdWriterMap = new HashMap<>();
        tableIdWriterMap.put("test.table", new RecordingSinkWriter(false));
        MultiTableWriterRunnable runnable = new MultiTableWriterRunnable(tableIdWriterMap, queue);
        Thread worker = new Thread(runnable);
        worker.start();

        Assertions.assertTrue(queue.awaitPollStarted());
        FutureTask<Boolean> lockProbe =
                new FutureTask<>(
                        () -> {
                            synchronized (runnable) {
                                return true;
                            }
                        });
        Thread lockProbeThread = new Thread(lockProbe);
        lockProbeThread.start();

        try {
            await().atMost(1, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(lockProbe.isDone()));
            Assertions.assertTrue(lockProbe.get());
        } finally {
            queue.releasePoll();
            worker.interrupt();
            worker.join(1000);
            lockProbeThread.join(1000);
        }
    }

    @Test
    public void testSingleWriterAcceptsNullTableId() throws IOException {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter onlyWriter = new RecordingSinkWriter(false);
        SinkIdentifier sinkIdentifier = SinkIdentifier.of(TablePath.DEFAULT.toString(), 0);
        sinkWriters.put(sinkIdentifier, onlyWriter);
        sinkWritersContext.put(sinkIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(sinkWriters, 1, sinkWritersContext);

        multiTableSinkWriter.write(buildRow(null, 1));
        Optional<MultiTableCommitInfo> commitInfo = multiTableSinkWriter.prepareCommit(1L);

        Assertions.assertTrue(commitInfo.isPresent());
        Assertions.assertEquals(1, onlyWriter.getWriteCount());
    }

    @Test
    public void testCloseWaitsForExecutorTermination() throws Exception {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter onlyWriter = new RecordingSinkWriter(false);
        SinkIdentifier sinkIdentifier = SinkIdentifier.of(TablePath.DEFAULT.toString(), 0);
        sinkWriters.put(sinkIdentifier, onlyWriter);
        sinkWritersContext.put(sinkIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(sinkWriters, 1, sinkWritersContext);
        ExecutorService executorService = getExecutorService(multiTableSinkWriter);
        CountDownLatch taskStarted = new CountDownLatch(1);
        CountDownLatch taskInterrupted = new CountDownLatch(1);
        CountDownLatch releaseTask = new CountDownLatch(1);
        AtomicReference<Throwable> releaserFailure = new AtomicReference<>();
        executorService.submit(
                () -> {
                    taskStarted.countDown();
                    try {
                        releaseTask.await();
                    } catch (InterruptedException e) {
                        taskInterrupted.countDown();
                        try {
                            releaseTask.await();
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    }
                });
        Assertions.assertTrue(taskStarted.await(1, TimeUnit.SECONDS));

        Thread delayedReleaser =
                new Thread(
                        () -> {
                            try {
                                if (!taskInterrupted.await(1, TimeUnit.SECONDS)) {
                                    releaserFailure.set(
                                            new AssertionError(
                                                    "executor task was not interrupted by close"));
                                    return;
                                }
                                Thread.sleep(500L);
                                releaseTask.countDown();
                            } catch (Throwable e) {
                                if (e instanceof InterruptedException) {
                                    Thread.currentThread().interrupt();
                                }
                                releaserFailure.set(e);
                            }
                        });
        delayedReleaser.start();

        try {
            long startedAt = System.nanoTime();
            multiTableSinkWriter.close();
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);

            Assertions.assertTrue(
                    elapsedMillis >= 400L, "close should wait for executor tasks to stop");
            Assertions.assertTrue(executorService.isTerminated());
        } finally {
            releaseTask.countDown();
            delayedReleaser.join(1000L);
        }
        Assertions.assertNull(releaserFailure.get());
    }

    @Test
    public void testWriteSuccessHandlerReportsAfterAsyncWriteCompletes() throws Exception {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        BlockingSuccessSinkWriter onlyWriter = new BlockingSuccessSinkWriter();
        SinkIdentifier sinkIdentifier = SinkIdentifier.of(TablePath.DEFAULT.toString(), 0);
        sinkWriters.put(sinkIdentifier, onlyWriter);
        sinkWritersContext.put(sinkIdentifier, new TestSinkWriterContext());

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(sinkWriters, 1, sinkWritersContext);
        CountDownLatch successReported = new CountDownLatch(1);
        AtomicReference<SeaTunnelRow> reportedRow = new AtomicReference<>();
        multiTableSinkWriter.setWriteSuccessHandler(
                row -> {
                    reportedRow.set(row);
                    successReported.countDown();
                });
        SeaTunnelRow row = buildRow(TablePath.DEFAULT.toString(), 1);

        multiTableSinkWriter.write(row);
        Assertions.assertTrue(onlyWriter.awaitWriteStarted());
        Assertions.assertEquals(1L, successReported.getCount());

        onlyWriter.releaseWrite();
        Assertions.assertTrue(successReported.await(1, TimeUnit.SECONDS));
        Assertions.assertSame(row, reportedRow.get());
    }

    @Test
    public void testExplicitDeprecatedSchemaChangeOverrideRemainsSupported() throws IOException {
        SchemaChangeEvent event = createAddColumnEvent();
        String tableId = event.tablePath().getFullName();
        LegacySchemaEvolutionSinkWriter legacyWriter = new LegacySchemaEvolutionSinkWriter();
        SinkIdentifier sinkIdentifier = SinkIdentifier.of(tableId, 0);
        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        Collections.singletonMap(sinkIdentifier, legacyWriter),
                        1,
                        Collections.singletonMap(sinkIdentifier, new TestSinkWriterContext()));

        multiTableSinkWriter.applySchemaChange(event);

        Assertions.assertEquals(1, legacyWriter.appliedCount.get());
    }

    @Test
    public void testLegacyCapabilitySurvivesFactoryCreateAndRestore() throws IOException {
        for (boolean restore : new boolean[] {false, true}) {
            SchemaChangeEvent event = createAddColumnEvent();
            TablePath table = event.tablePath();
            LegacySchemaEvolutionSinkWriter legacy = new LegacySchemaEvolutionSinkWriter();
            Map<TablePath, SeaTunnelSink> sinks =
                    Collections.singletonMap(table, new TestSeaTunnelSink(legacy));
            Map<String, Object> options = new HashMap<>();
            options.put(SinkConnectorCommonOptions.MULTI_TABLE_SINK_REPLICA.key(), 1);
            MultiTableSink sink =
                    new MultiTableSink(
                            new MultiTableFactoryContext(
                                    ReadonlyConfig.fromMap(options),
                                    Thread.currentThread().getContextClassLoader(),
                                    sinks));
            MultiTableState state =
                    new MultiTableState(
                            Collections.singletonMap(
                                    SinkIdentifier.of(table.toString(), 0),
                                    Collections.emptyList()));
            SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> writer =
                    restore
                            ? sink.restoreWriter(
                                    new TestSinkWriterContext(), Collections.singletonList(state))
                            : sink.createWriter(new TestSinkWriterContext());
            try {
                writer.applySchemaChange(event);
                Assertions.assertEquals(1, legacy.appliedCount.get());
            } finally {
                writer.close();
            }
        }
    }

    @Test
    public void testInheritedNoOpSchemaChangeMethodIsDroppedDuringCompatibilityWindow()
            throws IOException {
        SchemaChangeEvent event = createAddColumnEvent();
        String tableId = event.tablePath().getFullName();
        TestSinkWriter noOpWriter = new TestSinkWriter();
        SinkIdentifier sinkIdentifier = SinkIdentifier.of(tableId, 0);
        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        Collections.singletonMap(sinkIdentifier, noOpWriter),
                        1,
                        Collections.singletonMap(sinkIdentifier, new TestSinkWriterContext()));

        multiTableSinkWriter.applySchemaChange(event);

        Assertions.assertFalse(
                SchemaChangePolicy.overridesDeprecatedSchemaChangeMethod(noOpWriter));
    }

    @Test
    public void testUnsupportedRowLayoutChangeFailsBeforeLegacyWriterApply() throws IOException {
        SchemaChangeEvent event = createAddColumnEvent();
        String tableId = event.tablePath().getFullName();
        LegacySchemaEvolutionSinkWriter legacyWriter = new LegacySchemaEvolutionSinkWriter();
        SinkIdentifier sinkIdentifier = SinkIdentifier.of(tableId, 0);
        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(
                        Collections.singletonMap(sinkIdentifier, legacyWriter),
                        1,
                        Collections.singletonMap(sinkIdentifier, new TestSinkWriterContext()),
                        MultiTableFailurePolicy.FAIL_FAST,
                        JobMode.BATCH,
                        Collections.emptyList(),
                        0,
                        0,
                        Collections.emptyMap(),
                        Collections.singletonMap(tableId, Collections.emptyList()));

        RuntimeException error =
                Assertions.assertThrows(
                        RuntimeException.class,
                        () -> multiTableSinkWriter.applySchemaChange(event));

        Assertions.assertTrue(error.getMessage().contains("not supported end to end"));
        Assertions.assertEquals(0, legacyWriter.appliedCount.get());
    }

    @Test
    public void testFailedTableMetadataIsSerializable() throws IOException {
        MultiTableFailedTable failedTable =
                MultiTableFailureHelper.buildFailedTable(
                        "test.skipped",
                        MultiTableFailurePhase.SINK_INIT,
                        "console",
                        new RuntimeException("startup failure"));
        DefaultSerializer<MultiTableFailedTable> serializer = new DefaultSerializer<>();

        byte[] bytes = serializer.serialize(failedTable);
        MultiTableFailedTable restored = serializer.deserialize(bytes);

        Assertions.assertEquals("test.skipped", restored.getTablePath());
        Assertions.assertEquals(MultiTableFailurePhase.SINK_INIT, restored.getPhase());
        Assertions.assertEquals("console", restored.getPluginName());
        Assertions.assertEquals("RuntimeException", restored.getExceptionClass());
        Assertions.assertEquals("startup failure", restored.getMessageSummary());
        Assertions.assertEquals(failedTable.getFirstFailureTime(), restored.getFirstFailureTime());
        Assertions.assertNull(restored.getCause());
    }

    @Test
    public void testMultiTableStateDeserializesPreFailedTablesCheckpoint() throws IOException {
        // Captured from the pre-PR MultiTableState shape that only had the states field.
        // The class UID for that shape is 5992121739651030596L by serialver.
        String preFailedTablesState =
                "rO0ABXNyADxvcmcuYXBhY2hlLnNlYXR1bm5lbC5hcGkuc2luay5tdWx0aXRhYmxlc2luay5NdWx0aVRhYmxlU3RhdGVTKEr5fsueRAIAAUwABnN0YXRlc3QAD0xqYXZhL3V0aWwvTWFwO3hwc3IAEWphdmEudXRpbC5IYXNoTWFwBQfawcMWYNEDAAJGAApsb2FkRmFjdG9ySQAJdGhyZXNob2xkeHA/QAAAAAAAAHcIAAAAEAAAAAB4";
        DefaultSerializer<MultiTableState> serializer = new DefaultSerializer<>();

        MultiTableState restored =
                serializer.deserialize(Base64.getDecoder().decode(preFailedTablesState));

        Assertions.assertNotNull(restored.getStates());
        Assertions.assertTrue(restored.getStates().isEmpty());
        Assertions.assertTrue(restored.getFailedTables().isEmpty());
    }

    /**
     * A primary key whose {@code hashCode()} is {@link Integer#MIN_VALUE} must still route to a
     * valid queue. {@code Math.abs(Integer.MIN_VALUE)} is itself negative, so the old routing
     * produced a negative index and the write failed with {@link IndexOutOfBoundsException}
     * whenever the replica count was not a power of two.
     */
    @Test
    public void testMinValuePrimaryKeyHashRoutesToValidQueue() throws IOException {
        // 3 is not a power of two, so Integer.MIN_VALUE % 3 == -2 under the old routing
        int replicaNum = 3;
        // Under the fix both rows route to (Integer.MIN_VALUE & Integer.MAX_VALUE) % 3 == 0.
        int expectedIndex = (Integer.MIN_VALUE & Integer.MAX_VALUE) % replicaNum;
        Assertions.assertEquals(0, expectedIndex);

        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter[] writersByIndex = new RecordingSinkWriter[replicaNum];
        for (int i = 0; i < replicaNum; i++) {
            SinkIdentifier identifier = SinkIdentifier.of("test.table", i);
            RecordingSinkWriter writer = new RecordingSinkWriter(false);
            writersByIndex[i] = writer;
            sinkWriters.put(identifier, writer);
            sinkWritersContext.put(identifier, new TestSinkWriterContext());
        }

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(sinkWriters, replicaNum, sinkWritersContext);

        // Integer.valueOf(Integer.MIN_VALUE).hashCode() and Long.valueOf(Long.MIN_VALUE)
        // .hashCode() are both Integer.MIN_VALUE
        SeaTunnelRow longKeyRow = new SeaTunnelRow(new Object[] {Long.MIN_VALUE});
        longKeyRow.setTableId("test.table");

        Assertions.assertDoesNotThrow(
                () -> multiTableSinkWriter.write(buildRow("test.table", Integer.MIN_VALUE)));
        Assertions.assertDoesNotThrow(() -> multiTableSinkWriter.write(longKeyRow));

        Optional<MultiTableCommitInfo> commitInfo = multiTableSinkWriter.prepareCommit(1L);
        Assertions.assertTrue(commitInfo.isPresent());

        int totalWrites =
                sinkWriters.values().stream()
                        .mapToInt(writer -> ((RecordingSinkWriter) writer).getWriteCount())
                        .sum();
        Assertions.assertEquals(2, totalWrites);

        // Pin the target queue exactly rather than only asserting no-throw: both rows must land
        // in queue 0 and nowhere else, so this fails if the routing regresses, not merely if it
        // throws.
        Assertions.assertEquals(2, writersByIndex[expectedIndex].getWriteCount());
        for (int i = 0; i < replicaNum; i++) {
            if (i != expectedIndex) {
                Assertions.assertEquals(0, writersByIndex[i].getWriteCount());
            }
        }
    }

    @Test
    public void testOrdinaryNegativeHashRoutesToMaskedIndex() throws IOException {
        // The fix is a general bitmask, not a special case for Integer.MIN_VALUE: it changes the
        // index for every negative hash, since Math.abs(h) is -h while h & Integer.MAX_VALUE is
        // h + 2^31. An INT primary key hashes to its own value, so this key's hash is -5, and:
        //   old routing: Math.abs(-5) % 3               == 2
        //   new routing: (-5 & Integer.MAX_VALUE) % 3   == 0
        // The resulting index is asserted exactly, not merely checked for being in range.
        int replicaNum = 3;
        int primaryKey = -5;
        int expectedIndex = (primaryKey & Integer.MAX_VALUE) % replicaNum;
        Assertions.assertEquals(0, expectedIndex);

        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter[] writersByIndex = new RecordingSinkWriter[replicaNum];
        for (int i = 0; i < replicaNum; i++) {
            SinkIdentifier identifier = SinkIdentifier.of("test.table", i);
            RecordingSinkWriter writer = new RecordingSinkWriter(false);
            writersByIndex[i] = writer;
            sinkWriters.put(identifier, writer);
            sinkWritersContext.put(identifier, new TestSinkWriterContext());
        }

        MultiTableSinkWriter multiTableSinkWriter =
                new MultiTableSinkWriter(sinkWriters, replicaNum, sinkWritersContext);

        multiTableSinkWriter.write(buildRow("test.table", primaryKey));

        Optional<MultiTableCommitInfo> commitInfo = multiTableSinkWriter.prepareCommit(1L);
        Assertions.assertTrue(commitInfo.isPresent());

        Assertions.assertEquals(1, writersByIndex[expectedIndex].getWriteCount());
        // Index 2 is where the old Math.abs routing would have sent this row.
        Assertions.assertEquals(0, writersByIndex[2].getWriteCount());
    }

    @Test
    public void testReplicaNumBelowOneIsRejectedWithTheOptionNamed() {
        // multi_table_sink_replica has no lower bound at the option layer, so 0 and negative
        // values reach MultiTableSink. replicaNum becomes the queue count and the thread-pool
        // size in MultiTableSinkWriter, where Executors.newFixedThreadPool(queueSize * 2)
        // rejects them with an IllegalArgumentException carrying no message at all. The
        // exception type is unchanged; what is asserted here is that it now names the option
        // and the offending value, and that it is raised before any writer is created.
        for (int replicaNum : new int[] {0, -1}) {
            IllegalArgumentException exception =
                    Assertions.assertThrows(
                            IllegalArgumentException.class, () -> buildMultiTableSink(replicaNum));
            Assertions.assertNotNull(exception.getMessage());
            Assertions.assertTrue(
                    exception
                            .getMessage()
                            .contains(SinkConnectorCommonOptions.MULTI_TABLE_SINK_REPLICA.key()),
                    "message must name the option, but was: " + exception.getMessage());
            Assertions.assertTrue(
                    exception.getMessage().contains(String.valueOf(replicaNum)),
                    "message must name the rejected value, but was: " + exception.getMessage());
        }
    }

    @Test
    public void testReplicaNumOfOneAndAboveStillBuilds() {
        // Guards the lower bound against being set too high: the smallest legal value and a
        // larger one must both still construct, so the check above cannot regress into
        // rejecting valid configuration.
        Assertions.assertDoesNotThrow(() -> buildMultiTableSink(1));
        Assertions.assertDoesNotThrow(() -> buildMultiTableSink(4));
    }

    @Test
    public void testReplicaNumDefaultsToOneWhenUnset() {
        // The default must remain a legal value, otherwise the new check would reject every
        // job that does not set the option explicitly.
        Map<String, Object> options = new HashMap<>();
        options.put(EnvCommonOptions.JOB_RETRY_TIMES.key(), 0);
        options.put(EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS.key(), 0);
        Map<TablePath, SeaTunnelSink> sinks = new HashMap<>();
        sinks.put(
                TablePath.of("test.table"), new TestSeaTunnelSink(new RecordingSinkWriter(false)));
        Assertions.assertDoesNotThrow(
                () ->
                        new MultiTableSink(
                                new MultiTableFactoryContext(
                                        ReadonlyConfig.fromMap(options),
                                        Thread.currentThread().getContextClassLoader(),
                                        sinks)));
    }

    @Test
    public void testOneReplicaAcceptsEveryModeWithoutAKey() throws IOException {
        List<ModeSinkWriter> writers =
                Arrays.asList(
                        new ModeSinkWriter(null, Optional.empty()),
                        new ModeSinkWriter(MultiTableSinkReplicaMode.KEYED, Optional.empty()),
                        new ModeSinkWriter(MultiTableSinkReplicaMode.RANDOM, Optional.empty()));
        for (ModeSinkWriter only : writers) {
            ModeSink sink = new ModeSink(index -> only);
            SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> writer =
                    replicaSink(1, sink).createWriter(new TestSinkWriterContext());
            try {
                for (int key = 0; key < 20; key++) {
                    writer.write(keyRow("db.t", key, 0));
                }
                writer.prepareCommit(1L);
            } finally {
                writer.close();
            }

            Assertions.assertEquals(1, sink.writers.size(), only.replicaMode().name());
            Assertions.assertEquals(20, only.rows.size(), only.replicaMode().name());
        }
    }

    @Test
    public void testWriterWithoutReplicaModeIsRejectedWithReplicasAndClosed() {
        ModeSink sink = new ModeSink(index -> new ModeSinkWriter(null, Optional.of(0)));
        IllegalArgumentException e =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> replicaSink(2, sink).createWriter(new TestSinkWriterContext()));

        String message = e.getMessage();
        Assertions.assertTrue(message.contains("'multi_table_sink_replica' is 2"), message);
        Assertions.assertTrue(message.contains("table 'db.t'"), message);
        Assertions.assertTrue(message.contains("connector 'ModeTest'"), message);
        Assertions.assertTrue(message.contains(ModeSinkWriter.class.getName()), message);
        Assertions.assertTrue(message.contains("neither KEYED nor RANDOM"), message);
        Assertions.assertTrue(message.contains("'multi_table_sink_replica' = 1"), message);
        // A key alone does not enable replicas, and every created writer is closed.
        Assertions.assertEquals(2, sink.writers.size());
        sink.writers.forEach(w -> Assertions.assertEquals(1, w.closeCount.get()));
    }

    @Test
    public void testRestoreChecksRestoredAndFreshWriters() {
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.UNSUPPORTED, Optional.empty()));
        Map<SinkIdentifier, List<?>> states = new HashMap<>();
        states.put(SinkIdentifier.of("db.t", 0), Collections.singletonList("state-0"));
        List<MultiTableState> checkpoint =
                Collections.singletonList(new MultiTableState(states, Collections.emptyList()));

        IllegalArgumentException e =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                replicaSink(2, sink)
                                        .restoreWriter(new TestSinkWriterContext(), checkpoint));

        Assertions.assertTrue(e.getMessage().contains("table 'db.t'"), e.getMessage());
        // Replica 0 was restored from its state and replica 1 was created fresh; both are closed.
        Assertions.assertEquals(1, sink.restoredWriters.get());
        Assertions.assertEquals(2, sink.writers.size());
        sink.writers.forEach(w -> Assertions.assertEquals(1, w.closeCount.get()));
    }

    @Test
    public void testRestoreWithTheSameLayoutRestoresEveryReplica() throws IOException {
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(0)));
        Map<SinkIdentifier, List<?>> states = new HashMap<>();
        states.put(SinkIdentifier.of("db.t", 0), Collections.singletonList("state-0"));
        states.put(SinkIdentifier.of("db.t", 1), Collections.singletonList("state-1"));
        List<MultiTableState> checkpoint =
                Collections.singletonList(new MultiTableState(states, Collections.emptyList()));

        SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> writer =
                replicaSink(2, sink).restoreWriter(new TestSinkWriterContext(), checkpoint);
        try {
            for (int key = 0; key < 20; key++) {
                writer.write(keyRow("db.t", key, 0));
            }
            writer.prepareCommit(1L);
        } finally {
            writer.close();
        }

        Assertions.assertEquals(2, sink.restoredWriters.get());
        Assertions.assertEquals(2, sink.writers.size());
        Assertions.assertEquals(20, sink.writers.stream().mapToInt(w -> w.rows.size()).sum());
    }

    /**
     * A checkpoint of two replicas restored with one: replica 1 has no writer any more, so its
     * state, which can hold pending commits, would be dropped. The restore fails before any writer
     * is created.
     */
    @Test
    public void testRestoreWithFewerReplicasFailsInsteadOfDroppingState() {
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(0)));
        Map<SinkIdentifier, List<?>> states = new HashMap<>();
        states.put(SinkIdentifier.of("db.t", 0), Collections.singletonList("state-0"));
        states.put(SinkIdentifier.of("db.t", 1), Collections.singletonList("state-1"));
        List<MultiTableState> checkpoint =
                Collections.singletonList(new MultiTableState(states, Collections.emptyList()));

        IllegalArgumentException e =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                replicaSink(1, sink)
                                        .restoreWriter(new TestSinkWriterContext(), checkpoint));

        String message = e.getMessage();
        Assertions.assertTrue(message.contains("writers [db.t#1]"), message);
        Assertions.assertTrue(message.contains("writers 0 to 0 of each table"), message);
        Assertions.assertTrue(message.contains("'multi_table_sink_replica' is 1"), message);
        Assertions.assertEquals(0, sink.writers.size());
    }

    /**
     * After the sink parallelism shrinks, subtask 0 also receives the state of the old subtask 1.
     * The replica count did not change, so the restore goes on, and every writer gets only the
     * state stored under its own index.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    public void testRestoreWithLowerParallelismKeepsTheOwnState(int replicaNum) throws IOException {
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(0)));
        List<MultiTableState> checkpoint = new ArrayList<>();
        for (int subtask = 0; subtask < 2; subtask++) {
            Map<SinkIdentifier, List<?>> states = new HashMap<>();
            for (int replica = 0; replica < replicaNum; replica++) {
                int index = subtask * replicaNum + replica;
                states.put(
                        SinkIdentifier.of("db.t", index),
                        Collections.singletonList("state-" + index));
            }
            checkpoint.add(new MultiTableState(states, Collections.emptyList()));
        }

        SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> writer =
                replicaSink(replicaNum, sink)
                        .restoreWriter(new TestSinkWriterContext(), checkpoint);
        try {
            Assertions.assertEquals(replicaNum, sink.restoredWriters.get());
            Assertions.assertEquals(replicaNum, sink.writers.size());
            Assertions.assertEquals(
                    replicaNum == 1
                            ? Collections.singletonList("state-0")
                            : Arrays.asList("state-0", "state-1"),
                    sink.restoredStates);
        } finally {
            writer.close();
        }
    }

    /** A changed replica count is rejected also when the parallelism changed with it. */
    @Test
    public void testRestoreWithFewerReplicasAndLowerParallelismFails() {
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(0)));
        List<MultiTableState> checkpoint = new ArrayList<>();
        for (int subtask = 0; subtask < 2; subtask++) {
            Map<SinkIdentifier, List<?>> states = new HashMap<>();
            states.put(SinkIdentifier.of("db.t", subtask * 2), Collections.singletonList("a"));
            // An empty state still counts as a writer of the checkpoint
            states.put(SinkIdentifier.of("db.t", subtask * 2 + 1), Collections.emptyList());
            checkpoint.add(new MultiTableState(states, Collections.emptyList()));
        }

        IllegalArgumentException e =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                replicaSink(1, sink)
                                        .restoreWriter(new TestSinkWriterContext(), checkpoint));

        Assertions.assertTrue(e.getMessage().contains("writers [db.t#2]"), e.getMessage());
        Assertions.assertEquals(0, sink.writers.size());
    }

    /**
     * Raising the option also moves the writers of every subtask above 0: with two replicas subtask
     * 1 kept writers 2 and 3, with three it restores writers 3 to 5, so writer 2 has no writer and
     * the restore fails.
     */
    @Test
    public void testRestoreWithMoreReplicasFailsForASubtaskAboveZero() {
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(0)));
        Map<SinkIdentifier, List<?>> states = new HashMap<>();
        states.put(SinkIdentifier.of("db.t", 2), Collections.singletonList("state-2"));
        states.put(SinkIdentifier.of("db.t", 3), Collections.singletonList("state-3"));
        List<MultiTableState> checkpoint =
                Collections.singletonList(new MultiTableState(states, Collections.emptyList()));
        SinkWriter.Context subtaskOne =
                new TestSinkWriterContext() {
                    @Override
                    public int getIndexOfSubtask() {
                        return 1;
                    }
                };

        IllegalArgumentException e =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> replicaSink(3, sink).restoreWriter(subtaskOne, checkpoint));

        String message = e.getMessage();
        Assertions.assertTrue(message.contains("writers [db.t#2]"), message);
        Assertions.assertTrue(message.contains("writers 3 to 5 of each table"), message);
        Assertions.assertTrue(message.contains("is changed, raised or reduced"), message);
        Assertions.assertEquals(0, sink.writers.size());
    }

    /**
     * Empty state loses nothing, and a table that the job no longer writes is not restored at all,
     * so neither stops the restore.
     */
    @Test
    public void testRestoreIgnoresEmptyStateAndTablesTheJobNoLongerWrites() throws IOException {
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(0)));
        Map<SinkIdentifier, List<?>> states = new HashMap<>();
        states.put(SinkIdentifier.of("db.t", 0), Collections.singletonList("state-0"));
        states.put(SinkIdentifier.of("db.t", 1), Collections.emptyList());
        states.put(SinkIdentifier.of("db.removed", 1), Collections.singletonList("state-r"));
        List<MultiTableState> checkpoint =
                Collections.singletonList(new MultiTableState(states, Collections.emptyList()));

        SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> writer =
                replicaSink(1, sink).restoreWriter(new TestSinkWriterContext(), checkpoint);
        try {
            Assertions.assertEquals(1, sink.restoredWriters.get());
            Assertions.assertEquals(1, sink.writers.size());
        } finally {
            writer.close();
        }
    }

    @Test
    public void testKeyedWriterNeedsAValidKey() {
        for (Optional<Integer> key : Arrays.asList(Optional.<Integer>empty(), Optional.of(-1))) {
            ModeSink sink =
                    new ModeSink(index -> new ModeSinkWriter(MultiTableSinkReplicaMode.KEYED, key));
            IllegalArgumentException e =
                    Assertions.assertThrows(
                            IllegalArgumentException.class,
                            () -> replicaSink(2, sink).createWriter(new TestSinkWriterContext()));
            Assertions.assertTrue(
                    e.getMessage().contains("declares KEYED, but primaryKey() returns"),
                    e.getMessage());
        }
    }

    @Test
    public void testReplicasOfOneTableMustAgree() {
        ModeSink differentKeys =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(index % 2)));
        ModeSink differentModes =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        index % 2 == 0
                                                ? MultiTableSinkReplicaMode.KEYED
                                                : MultiTableSinkReplicaMode.RANDOM,
                                        Optional.of(0)));
        for (ModeSink sink : Arrays.asList(differentKeys, differentModes)) {
            IllegalArgumentException e =
                    Assertions.assertThrows(
                            IllegalArgumentException.class,
                            () -> replicaSink(2, sink).createWriter(new TestSinkWriterContext()));
            Assertions.assertTrue(e.getMessage().contains("do not agree"), e.getMessage());
        }
    }

    @Test
    public void testKeyedRoutingKeepsTheLastChangeOfEachKeyWhenOneReplicaIsSlow()
            throws IOException {
        // Replica 0 sleeps before each write, so two changes of one key that reached different
        // replicas would land out of order. In a single-table writer, rows with a missing table id
        // or one that names no table belong to that table and must route the same way.
        for (String tableId : Arrays.asList("db.t", null, "", "Optional[db.t]")) {
            Map<Object, Object> destination = new ConcurrentHashMap<>();
            ModeSink sink =
                    new ModeSink(
                            index ->
                                    new ModeSinkWriter(
                                            MultiTableSinkReplicaMode.KEYED,
                                            Optional.of(0),
                                            index == 0 ? 2 : 0,
                                            destination));
            SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> writer =
                    replicaSink(4, sink).createWriter(new TestSinkWriterContext());
            int keys = 40;
            int versions = 5;
            try {
                for (int version = 0; version < versions; version++) {
                    for (int key = 0; key < keys; key++) {
                        writer.write(keyRow(tableId, key, version));
                    }
                }
                writer.prepareCommit(1L);
            } finally {
                writer.close();
            }

            Map<Object, Set<Integer>> replicasOfKey = new HashMap<>();
            for (int replica = 0; replica < sink.writers.size(); replica++) {
                for (Object[] row : sink.writers.get(replica).rows) {
                    replicasOfKey.computeIfAbsent(row[0], k -> new HashSet<>()).add(replica);
                }
            }
            List<Integer> staleKeys = new ArrayList<>();
            for (int key = 0; key < keys; key++) {
                if (!Integer.valueOf(versions - 1).equals(destination.get(key))) {
                    staleKeys.add(key);
                }
            }
            Assertions.assertTrue(
                    staleKeys.isEmpty(),
                    "table id " + tableId + ": keys ended on an older change: " + staleKeys);
            for (int key = 0; key < keys; key++) {
                Assertions.assertEquals(
                        1,
                        replicasOfKey.get(key).size(),
                        "table id " + tableId + ", key " + key + " was split over replicas");
            }
        }
    }

    /**
     * A RANDOM writer is not routed by its key: every row has the same key value, so hash routing
     * would put all of them on one replica. The random source is replaced with a round robin, so
     * the spread is exact instead of likely.
     */
    @Test
    public void testRandomWriterSpreadsRowsEvenWhenItHasAKey() throws IOException {
        for (Optional<Integer> key : Arrays.asList(Optional.<Integer>empty(), Optional.of(0))) {
            ModeSink sink =
                    new ModeSink(
                            index -> new ModeSinkWriter(MultiTableSinkReplicaMode.RANDOM, key));
            MultiTableSinkWriter writer =
                    (MultiTableSinkWriter)
                            replicaSink(3, sink).createWriter(new TestSinkWriterContext());
            writer.random = roundRobin();
            try {
                for (int version = 0; version < 300; version++) {
                    writer.write(keyRow("db.t", 7, version));
                }
                writer.prepareCommit(1L);
            } finally {
                writer.close();
            }

            Assertions.assertEquals(3, sink.writers.size(), "key " + key);
            sink.writers.forEach(w -> Assertions.assertEquals(100, w.rows.size(), "key " + key));
        }
    }

    /** A random source that returns 0, 1, 2, ... modulo the bound. */
    private static Random roundRobin() {
        return new Random() {
            private int next;

            @Override
            public int nextInt(int bound) {
                return next++ % bound;
            }
        };
    }

    @Test
    public void testEachAcceptedRowIsWrittenOnce() throws IOException {
        for (MultiTableSinkReplicaMode mode :
                Arrays.asList(MultiTableSinkReplicaMode.KEYED, MultiTableSinkReplicaMode.RANDOM)) {
            for (int replicas : new int[] {1, 3}) {
                ModeSink sink = new ModeSink(index -> new ModeSinkWriter(mode, Optional.of(0)));
                SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> writer =
                        replicaSink(replicas, sink).createWriter(new TestSinkWriterContext());
                int rows = 200;
                try {
                    for (int version = 0; version < rows; version++) {
                        writer.write(keyRow("db.t", version % 20, version));
                    }
                    writer.prepareCommit(1L);
                } finally {
                    writer.close();
                }

                List<Object> written = new ArrayList<>();
                sink.writers.forEach(w -> w.rows.forEach(row -> written.add(row[1])));
                String label = mode + " with " + replicas + " replicas";
                Assertions.assertEquals(rows, written.size(), label);
                Assertions.assertEquals(rows, new HashSet<>(written).size(), label);
            }
        }
    }

    @Test
    public void testRowOfAnUnresolvedTableFollowsTheFailurePolicy() throws IOException {
        // With two tables, a row whose table id is missing or names neither cannot be resolved.
        for (String tableId : Arrays.asList("test.other", null)) {
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
            Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
            for (String table : Arrays.asList("test.a", "test.b")) {
                sinkWriters.put(SinkIdentifier.of(table, 0), new RecordingSinkWriter(false));
                sinkWritersContext.put(SinkIdentifier.of(table, 0), new TestSinkWriterContext());
            }
            MultiTableSinkWriter failFast =
                    new MultiTableSinkWriter(
                            sinkWriters,
                            1,
                            sinkWritersContext,
                            MultiTableFailurePolicy.FAIL_FAST,
                            JobMode.BATCH);
            try {
                RuntimeException e =
                        Assertions.assertThrows(
                                RuntimeException.class, () -> failFast.write(buildRow(tableId, 1)));
                Assertions.assertTrue(
                        e.getMessage().contains("can not write table: " + tableId), e.getMessage());
            } finally {
                failFast.close();
            }
        }

        // Under CONTINUE_OTHER_TABLES the unknown table is isolated and the known one keeps going.
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext = new HashMap<>();
        RecordingSinkWriter healthy = new RecordingSinkWriter(false);
        sinkWriters.put(SinkIdentifier.of("test.a", 0), healthy);
        sinkWriters.put(SinkIdentifier.of("test.b", 0), new RecordingSinkWriter(false));
        sinkWriters.keySet().forEach(id -> sinkWritersContext.put(id, new TestSinkWriterContext()));
        MultiTableSinkWriter continueOthers =
                new MultiTableSinkWriter(
                        sinkWriters,
                        1,
                        sinkWritersContext,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH);
        continueOthers.write(buildRow("test.other", 1));
        continueOthers.write(buildRow("test.a", 2));
        continueOthers.prepareCommit(1L);
        Assertions.assertEquals(1, healthy.getWriteCount());
        IOException closeException =
                Assertions.assertThrows(IOException.class, continueOthers::close);
        Assertions.assertTrue(
                MultiTableFailureHelper.isIsolatedFailure(closeException.getMessage()));
        Assertions.assertTrue(
                closeException.getMessage().contains("table=test.other"),
                closeException.getMessage());
    }

    @Test
    public void testKeyOutsideTheRowFailsWithTheTableAndIndex() throws IOException {
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(5)));
        SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> writer =
                replicaSink(2, sink).createWriter(new TestSinkWriterContext());

        try {
            IllegalStateException e =
                    Assertions.assertThrows(
                            IllegalStateException.class, () -> writer.write(keyRow("db.t", 1, 0)));
            Assertions.assertTrue(e.getMessage().contains("table 'db.t'"), e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("key index 5"), e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("2 fields"), e.getMessage());
        } finally {
            writer.close();
        }
    }

    @Test
    public void testKeyOutsideTheRowFailsOnlyItsTableUnderContinueOtherTables() throws IOException {
        // db.t declares a key index outside its rows, db.u a valid one.
        ModeSink badKey =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(5)));
        ModeSink goodKey =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(0)));
        Map<String, Object> options = new HashMap<>();
        options.put(SinkConnectorCommonOptions.MULTI_TABLE_SINK_REPLICA.key(), 2);
        options.put(
                MultiTableCommonOptions.MULTI_TABLE_FAILURE_POLICY.key(),
                MultiTableFailurePolicy.CONTINUE_OTHER_TABLES.name());
        options.put(EnvCommonOptions.JOB_RETRY_TIMES.key(), 0);
        options.put(EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS.key(), 0);
        Map<TablePath, SeaTunnelSink> sinks = new HashMap<>();
        sinks.put(TablePath.of("db.t"), badKey);
        sinks.put(TablePath.of("db.u"), goodKey);
        SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> writer =
                new MultiTableSink(
                                new MultiTableFactoryContext(
                                        ReadonlyConfig.fromMap(options),
                                        Thread.currentThread().getContextClassLoader(),
                                        sinks))
                        .createWriter(new TestSinkWriterContext());

        writer.write(keyRow("db.t", 1, 0));
        writer.write(keyRow("db.u", 1, 0));
        writer.write(keyRow("db.t", 2, 0));
        writer.write(keyRow("db.u", 2, 0));
        writer.prepareCommit(1L);

        IOException closeException = Assertions.assertThrows(IOException.class, writer::close);
        Assertions.assertTrue(
                MultiTableFailureHelper.isIsolatedFailure(closeException.getMessage()),
                closeException.getMessage());
        Assertions.assertTrue(
                closeException.getMessage().contains("table=db.t"), closeException.getMessage());
        Assertions.assertTrue(
                closeException.getMessage().contains("key index 5"), closeException.getMessage());
        badKey.writers.forEach(w -> Assertions.assertTrue(w.rows.isEmpty()));
        Assertions.assertEquals(
                2, goodKey.writers.stream().mapToInt(w -> w.rows.size()).sum(), "db.u rows");
    }

    @Test
    public void testRowWithoutFieldsReachesTheQueueWorkerWithKeyedRouting() throws IOException {
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.KEYED, Optional.of(0)));
        SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState> writer =
                replicaSink(2, sink).createWriter(new TestSinkWriterContext());
        SeaTunnelRow controlRow = new SeaTunnelRow(new Object[0]);
        controlRow.setTableId("db.t");

        try {
            writer.write(controlRow);
            writer.write(keyRow("db.t", 1, 0));
            writer.prepareCommit(1L);
        } finally {
            writer.close();
        }

        // The queue worker skips the row without fields; only the keyed row is written.
        Assertions.assertEquals(
                1, sink.writers.stream().mapToInt(w -> w.rows.size()).sum(), "rows written");
    }

    @Test
    public void testCreatedWritersAreClosedWhenAnotherWriterCannotBeCreated() {
        ModeSink sink =
                new ModeSink(
                        index -> {
                            if (index == 2) {
                                throw new IllegalStateException("cannot open writer 2");
                            }
                            return new ModeSinkWriter(
                                    MultiTableSinkReplicaMode.RANDOM, Optional.empty());
                        });
        IllegalStateException e =
                Assertions.assertThrows(
                        IllegalStateException.class,
                        () -> replicaSink(3, sink).createWriter(new TestSinkWriterContext()));

        Assertions.assertEquals("cannot open writer 2", e.getMessage());
        Assertions.assertEquals(2, sink.writers.size());
        sink.writers.forEach(w -> Assertions.assertEquals(1, w.closeCount.get()));
    }

    @Test
    public void testWritersAreClosedWhenTheSharedResourceCannotBeCreated() {
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.RANDOM, Optional.empty()) {
                                    @Override
                                    public MultiTableResourceManager initMultiTableResourceManager(
                                            int tableSize, int queueSize) {
                                        throw new IllegalStateException("no shared connection");
                                    }
                                });
        IllegalStateException e =
                Assertions.assertThrows(
                        IllegalStateException.class,
                        () -> replicaSink(2, sink).createWriter(new TestSinkWriterContext()));

        Assertions.assertEquals("no shared connection", e.getMessage());
        Assertions.assertEquals(2, sink.writers.size());
        sink.writers.forEach(w -> Assertions.assertEquals(1, w.closeCount.get()));
    }

    /** The set-up and close() can throw the same instance, for example from one failed future. */
    @Test
    public void testEverythingIsClosedWhenSetUpAndCloseThrowTheSameError() {
        IllegalStateException error = new IllegalStateException("shared client failed");
        AtomicInteger closedManagers = new AtomicInteger();
        MultiTableResourceManager<Object> manager =
                new MultiTableResourceManager<Object>() {
                    @Override
                    public void close() {
                        closedManagers.incrementAndGet();
                        throw error;
                    }
                };
        ModeSink sink =
                new ModeSink(
                        index ->
                                new ModeSinkWriter(
                                        MultiTableSinkReplicaMode.RANDOM, Optional.empty()) {
                                    @Override
                                    public MultiTableResourceManager initMultiTableResourceManager(
                                            int tableSize, int queueSize) {
                                        return manager;
                                    }

                                    @Override
                                    public void setMultiTableResourceManager(
                                            MultiTableResourceManager resourceManager,
                                            int queueIndex) {
                                        if (queueIndex == 1) {
                                            throw error;
                                        }
                                    }

                                    @Override
                                    public void close() {
                                        super.close();
                                        throw error;
                                    }
                                });
        Map<SinkIdentifier, List<?>> states = new HashMap<>();
        for (int index = 0; index < 3; index++) {
            states.put(SinkIdentifier.of("db.t", index), Collections.singletonList("s" + index));
        }
        List<MultiTableState> checkpoint =
                Collections.singletonList(new MultiTableState(states, Collections.emptyList()));

        Assertions.assertSame(
                error,
                Assertions.assertThrows(
                        RuntimeException.class,
                        () -> replicaSink(3, sink).createWriter(new TestSinkWriterContext())));
        Assertions.assertSame(
                error,
                Assertions.assertThrows(
                        RuntimeException.class,
                        () ->
                                replicaSink(3, sink)
                                        .restoreWriter(new TestSinkWriterContext(), checkpoint)));

        Assertions.assertEquals(3, sink.restoredWriters.get());
        Assertions.assertEquals(6, sink.writers.size());
        sink.writers.forEach(w -> Assertions.assertEquals(1, w.closeCount.get()));
        Assertions.assertEquals(2, closedManagers.get());
    }

    @Test
    public void testReplicaErrorListsAtMostTenTables() {
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> writers = new HashMap<>();
        for (int table = 0; table < 12; table++) {
            for (int index = 0; index < 2; index++) {
                writers.put(
                        SinkIdentifier.of(String.format("db.t%02d", table), index),
                        new ModeSinkWriter(null, Optional.empty()));
            }
        }
        IllegalArgumentException e =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                MultiTableSinkWriter.validateReplicaRouting(
                                        writers, 2, Collections.emptyMap()));

        Assertions.assertTrue(e.getMessage().contains("table 'db.t09'"), e.getMessage());
        Assertions.assertFalse(e.getMessage().contains("table 'db.t10'"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("and 2 more tables"), e.getMessage());
    }

    @Test
    public void testReplicaCheckCanBeRunForWritersAddedLater() {
        // A path that adds the writers of a new table at runtime runs the same check first.
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> keyed = new HashMap<>();
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> unsupported = new HashMap<>();
        for (int index = 0; index < 2; index++) {
            keyed.put(
                    SinkIdentifier.of("db.new", index),
                    new ModeSinkWriter(MultiTableSinkReplicaMode.KEYED, Optional.of(1)));
            unsupported.put(
                    SinkIdentifier.of("db.new", index),
                    new ModeSinkWriter(MultiTableSinkReplicaMode.UNSUPPORTED, Optional.of(1)));
        }
        Map<String, String> names = Collections.singletonMap("db.new", "ModeTest");

        Assertions.assertDoesNotThrow(
                () -> MultiTableSinkWriter.validateReplicaRouting(keyed, 2, names));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> MultiTableSinkWriter.validateReplicaRouting(unsupported, 2, names));
    }

    private static MultiTableSink replicaSink(int replicaNum, SeaTunnelSink sink) {
        Map<String, Object> options = new HashMap<>();
        options.put(SinkConnectorCommonOptions.MULTI_TABLE_SINK_REPLICA.key(), replicaNum);
        options.put(EnvCommonOptions.JOB_RETRY_TIMES.key(), 0);
        options.put(EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS.key(), 0);
        Map<TablePath, SeaTunnelSink> sinks = new HashMap<>();
        sinks.put(TablePath.of("db.t"), sink);
        return new MultiTableSink(
                new MultiTableFactoryContext(
                        ReadonlyConfig.fromMap(options),
                        Thread.currentThread().getContextClassLoader(),
                        sinks));
    }

    private static SeaTunnelRow keyRow(String tableId, int key, int version) {
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {key, version});
        if (tableId != null) {
            row.setTableId(tableId);
        }
        return row;
    }

    private MultiTableSink buildMultiTableSink(int replicaNum) {
        Map<String, Object> options = new HashMap<>();
        options.put(SinkConnectorCommonOptions.MULTI_TABLE_SINK_REPLICA.key(), replicaNum);
        options.put(EnvCommonOptions.JOB_RETRY_TIMES.key(), 0);
        options.put(EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS.key(), 0);
        Map<TablePath, SeaTunnelSink> sinks = new HashMap<>();
        sinks.put(
                TablePath.of("test.table"), new TestSeaTunnelSink(new RecordingSinkWriter(false)));
        return new MultiTableSink(
                new MultiTableFactoryContext(
                        ReadonlyConfig.fromMap(options),
                        Thread.currentThread().getContextClassLoader(),
                        sinks));
    }

    private SeaTunnelRow buildRow(String tableId, int value) {
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {value});
        row.setTableId(tableId);
        return row;
    }

    private static Set<String> cachedTables(MultiTableSinkWriter writer, String cacheField)
            throws Exception {
        Field field = MultiTableSinkWriter.class.getDeclaredField(cacheField);
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<String, ?> cache = (Map<String, ?>) field.get(writer);
        return new HashSet<>(cache.keySet());
    }

    private ExecutorService getExecutorService(MultiTableSinkWriter multiTableSinkWriter)
            throws Exception {
        Field executorServiceField = MultiTableSinkWriter.class.getDeclaredField("executorService");
        executorServiceField.setAccessible(true);
        return (ExecutorService) executorServiceField.get(multiTableSinkWriter);
    }

    private SchemaChangeEvent createAddColumnEvent() {
        return AlterTableAddColumnEvent.add(
                TableIdentifier.of("catalog", "database", "table"),
                PhysicalColumn.of("added_col", BasicType.STRING_TYPE, 64L, true, null, null));
    }

    static class TestSinkWriter
            implements SinkWriter<SeaTunnelRow, TestSinkState, Object>,
                    SupportMultiTableSinkWriter {
        @Override
        public void write(SeaTunnelRow seaTunnelRow) {}

        @Override
        public Optional<TestSinkState> prepareCommit() throws IOException {
            return Optional.of(new TestSinkState("test"));
        }

        @Override
        public List<Object> snapshotState(long checkpointId) throws IOException {
            return SinkWriter.super.snapshotState(checkpointId);
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() throws IOException {}

        @Override
        public Optional<Integer> primaryKey() {
            return Optional.of(0);
        }

        @Override
        public MultiTableSinkReplicaMode replicaMode() {
            return MultiTableSinkReplicaMode.KEYED;
        }
    }

    static class RecordingSinkWriter extends TestSinkWriter {
        private final boolean failOnWrite;
        private final boolean interruptAfterWrite;
        private final AtomicInteger writeCount = new AtomicInteger();

        RecordingSinkWriter(boolean failOnWrite) {
            this(failOnWrite, false);
        }

        RecordingSinkWriter(boolean failOnWrite, boolean interruptAfterWrite) {
            this.failOnWrite = failOnWrite;
            this.interruptAfterWrite = interruptAfterWrite;
        }

        @Override
        public void write(SeaTunnelRow seaTunnelRow) {
            writeCount.incrementAndGet();
            if (failOnWrite) {
                throw new RuntimeException("intentional sink failure");
            }
            if (interruptAfterWrite) {
                Thread.currentThread().interrupt();
            }
        }

        int getWriteCount() {
            return writeCount.get();
        }
    }

    static class CloseFailingSinkWriter extends RecordingSinkWriter {
        CloseFailingSinkWriter(boolean failOnWrite) {
            super(failOnWrite);
        }

        @Override
        public void close() throws IOException {
            throw new IOException("intentional close failure");
        }
    }

    static class BlockingSuccessSinkWriter extends RecordingSinkWriter {
        private final CountDownLatch writeStarted = new CountDownLatch(1);
        private final CountDownLatch releaseWrite = new CountDownLatch(1);

        BlockingSuccessSinkWriter() {
            super(false);
        }

        @Override
        public void write(SeaTunnelRow seaTunnelRow) {
            writeStarted.countDown();
            try {
                Assertions.assertTrue(releaseWrite.await(1, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
            super.write(seaTunnelRow);
        }

        boolean awaitWriteStarted() throws InterruptedException {
            return writeStarted.await(1, TimeUnit.SECONDS);
        }

        void releaseWrite() {
            releaseWrite.countDown();
        }
    }

    static class LegacySchemaEvolutionSinkWriter extends TestSinkWriter {
        private final AtomicInteger appliedCount = new AtomicInteger();

        @Override
        public void applySchemaChange(SchemaChangeEvent event) {
            appliedCount.incrementAndGet();
        }
    }

    static class RetryableWriteSinkWriter extends RecordingSinkWriter {
        private final int failuresBeforeSuccess;

        RetryableWriteSinkWriter(int failuresBeforeSuccess) {
            super(false);
            this.failuresBeforeSuccess = failuresBeforeSuccess;
        }

        @Override
        public void write(SeaTunnelRow seaTunnelRow) {
            super.write(seaTunnelRow);
            if (getWriteCount() <= failuresBeforeSuccess) {
                throw new RuntimeException("temporary sink failure");
            }
        }
    }

    static class PrepareCommitRetrySinkWriter extends RecordingSinkWriter {
        private final int failuresBeforeSuccess;
        private final AtomicInteger prepareCommitCount = new AtomicInteger();

        PrepareCommitRetrySinkWriter(int failuresBeforeSuccess) {
            super(false);
            this.failuresBeforeSuccess = failuresBeforeSuccess;
        }

        @Override
        public Optional<TestSinkState> prepareCommit(long checkpointId) throws IOException {
            int count = prepareCommitCount.incrementAndGet();
            if (count <= failuresBeforeSuccess) {
                throw new IOException("temporary prepare commit failure");
            }
            return Optional.of(new TestSinkState("retry"));
        }

        int getPrepareCommitCount() {
            return prepareCommitCount.get();
        }
    }

    static class FatalPrepareCommitSinkWriter extends RecordingSinkWriter {
        private final AtomicInteger prepareCommitCount = new AtomicInteger();

        FatalPrepareCommitSinkWriter() {
            super(false);
        }

        @Override
        public Optional<TestSinkState> prepareCommit(long checkpointId) {
            prepareCommitCount.incrementAndGet();
            throw new RowErrorHandlingFatalException(
                    "fatal collector failure", new RuntimeException("fatal collector failure"));
        }

        int getPrepareCommitCount() {
            return prepareCommitCount.get();
        }
    }

    static class SnapshotRetrySinkWriter extends RecordingSinkWriter {
        private final int failuresBeforeSuccess;
        private final AtomicInteger snapshotAttemptCount = new AtomicInteger();
        private final AtomicInteger snapshotCount = new AtomicInteger();

        SnapshotRetrySinkWriter(int failuresBeforeSuccess) {
            super(false);
            this.failuresBeforeSuccess = failuresBeforeSuccess;
        }

        @Override
        public List<Object> snapshotState(long checkpointId) throws IOException {
            int count = snapshotAttemptCount.incrementAndGet();
            if (count <= failuresBeforeSuccess) {
                throw new IOException("temporary snapshot failure");
            }
            snapshotCount.incrementAndGet();
            return Collections.singletonList(new TestSinkState("snapshot"));
        }

        int getSnapshotAttemptCount() {
            return snapshotAttemptCount.get();
        }

        int getSnapshotCount() {
            return snapshotCount.get();
        }
    }

    static class FatalSnapshotSinkWriter extends RecordingSinkWriter {
        private final AtomicInteger snapshotAttemptCount = new AtomicInteger();

        FatalSnapshotSinkWriter() {
            super(false);
        }

        @Override
        public List<Object> snapshotState(long checkpointId) {
            snapshotAttemptCount.incrementAndGet();
            throw new RowErrorHandlingFatalException(
                    "fatal collector failure", new RuntimeException("fatal collector failure"));
        }

        int getSnapshotAttemptCount() {
            return snapshotAttemptCount.get();
        }
    }

    static class GuardedWriterMap extends HashMap<String, SinkWriter<SeaTunnelRow, ?, ?>> {
        private static final long serialVersionUID = 1L;

        private Object requiredLock;

        void setRequiredLock(Object requiredLock) {
            this.requiredLock = requiredLock;
        }

        @Override
        public SinkWriter<SeaTunnelRow, ?, ?> get(Object key) {
            assertLocked();
            return super.get(key);
        }

        private void assertLocked() {
            if (requiredLock != null && !Thread.holdsLock(requiredLock)) {
                throw new AssertionError("table writer map must be read under runnable lock");
            }
        }
    }

    static class BlockingPollQueue
            extends LinkedBlockingQueue<MultiTableWriterRunnable.QueueElement> {
        private static final long serialVersionUID = 1L;

        private final CountDownLatch pollStarted = new CountDownLatch(1);
        private final CountDownLatch releasePoll = new CountDownLatch(1);

        @Override
        public MultiTableWriterRunnable.QueueElement poll(long timeout, TimeUnit unit)
                throws InterruptedException {
            pollStarted.countDown();
            releasePoll.await();
            return null;
        }

        boolean awaitPollStarted() throws InterruptedException {
            return pollStarted.await(1, TimeUnit.SECONDS);
        }

        void releasePoll() {
            releasePoll.countDown();
        }
    }

    static class TestSeaTunnelSink
            implements SeaTunnelSink<SeaTunnelRow, Object, TestSinkState, Object> {
        private final SinkWriter<SeaTunnelRow, TestSinkState, Object> writer;

        TestSeaTunnelSink(SinkWriter<SeaTunnelRow, TestSinkState, Object> writer) {
            this.writer = writer;
        }

        @Override
        public String getPluginName() {
            return "test";
        }

        @Override
        public SinkWriter<SeaTunnelRow, TestSinkState, Object> createWriter(
                SinkWriter.Context context) {
            return writer;
        }

        @Override
        public SinkWriter<SeaTunnelRow, TestSinkState, Object> restoreWriter(
                SinkWriter.Context context, List<Object> states) {
            return writer;
        }
    }

    static class ThrowingRestoreSink extends TestSeaTunnelSink {
        ThrowingRestoreSink() {
            super(new RecordingSinkWriter(false));
        }

        @Override
        public SinkWriter<SeaTunnelRow, TestSinkState, Object> createWriter(
                SinkWriter.Context context) {
            throw new AssertionError("failed table writer should not be created");
        }

        @Override
        public SinkWriter<SeaTunnelRow, TestSinkState, Object> restoreWriter(
                SinkWriter.Context context, List<Object> states) {
            throw new AssertionError("failed table writer should not be restored");
        }
    }

    /**
     * A writer with the replica mode and key set by the test. It records rows and closes, can sleep
     * before each write, and can apply rows to a shared destination as {@code key -> version}.
     */
    static class ModeSinkWriter extends TestSinkWriter {
        private final MultiTableSinkReplicaMode mode;
        private final Optional<Integer> key;
        private final long delayMillis;
        private final Map<Object, Object> destination;
        private final List<Object[]> rows = Collections.synchronizedList(new ArrayList<>());
        private final AtomicInteger closeCount = new AtomicInteger();

        /** {@code mode} null keeps the interface default. */
        ModeSinkWriter(MultiTableSinkReplicaMode mode, Optional<Integer> key) {
            this(mode, key, 0, null);
        }

        ModeSinkWriter(
                MultiTableSinkReplicaMode mode,
                Optional<Integer> key,
                long delayMillis,
                Map<Object, Object> destination) {
            this.mode = mode;
            this.key = key;
            this.delayMillis = delayMillis;
            this.destination = destination;
        }

        @Override
        public void write(SeaTunnelRow row) {
            if (delayMillis > 0) {
                try {
                    TimeUnit.MILLISECONDS.sleep(delayMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            rows.add(row.getFields());
            if (destination != null) {
                destination.put(row.getField(0), row.getField(1));
            }
        }

        @Override
        public Optional<Integer> primaryKey() {
            return key;
        }

        @Override
        public MultiTableSinkReplicaMode replicaMode() {
            return mode == null ? MultiTableSinkReplicaMode.UNSUPPORTED : mode;
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }
    }

    /** A sink that builds one {@link ModeSinkWriter} per writer index and keeps them in order. */
    static class ModeSink implements SeaTunnelSink<SeaTunnelRow, Object, TestSinkState, Object> {
        private final transient IntFunction<ModeSinkWriter> factory;
        private final List<ModeSinkWriter> writers =
                Collections.synchronizedList(new ArrayList<>());
        private final AtomicInteger restoredWriters = new AtomicInteger();
        private final List<Object> restoredStates = new ArrayList<>();

        ModeSink(IntFunction<ModeSinkWriter> factory) {
            this.factory = factory;
        }

        @Override
        public String getPluginName() {
            return "ModeTest";
        }

        @Override
        public SinkWriter<SeaTunnelRow, TestSinkState, Object> createWriter(
                SinkWriter.Context context) {
            ModeSinkWriter writer = factory.apply(context.getIndexOfSubtask());
            writers.add(writer);
            return writer;
        }

        @Override
        public SinkWriter<SeaTunnelRow, TestSinkState, Object> restoreWriter(
                SinkWriter.Context context, List<Object> states) {
            restoredWriters.incrementAndGet();
            restoredStates.addAll(states);
            return createWriter(context);
        }
    }

    static class TestSinkWriterContext implements SinkWriter.Context {

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return new DefaultEventProcessor();
        }
    }

    @Data
    @AllArgsConstructor
    static class TestSinkState implements Serializable {
        private String state;
    }
}
