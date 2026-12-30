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

package org.apache.seatunnel.engine.server.task.error;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.function.RunnableWithException;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.policy.TaskExecutionLease;
import org.apache.seatunnel.engine.server.execution.policy.TaskExecutionPolicy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DefaultErrorSinkWriterTest {

    @Test
    void errorRoutingRequiresBothRouteModeAndAConfiguredSink() {
        StageErrorConfig logOnly =
                StageErrorConfig.builder()
                        .mode(ErrorHandlerMode.LOG)
                        .sink(new ErrorSinkConfig("Console", null, Collections.emptyMap()))
                        .build();
        StageErrorConfig noSink =
                StageErrorConfig.builder()
                        .mode(ErrorHandlerMode.ROUTE)
                        .sink(ErrorSinkConfig.empty())
                        .build();

        assertNull(ErrorSinkWriterFactory.create(logOnly, null, null, null, null));
        assertNull(ErrorSinkWriterFactory.create(noSink, null, null, null, null));
    }

    @Test
    void errorSinkOpensWithTheStageLeaseBeforeAcceptingWrites() throws Exception {
        StageErrorConfig config =
                StageErrorConfig.builder()
                        .mode(ErrorHandlerMode.ROUTE)
                        .sink(new ErrorSinkConfig("Console", null, Collections.emptyMap()))
                        .build();
        TaskLocation location = new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 0, 0);
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        TaskExecutionLease lease = Mockito.mock(TaskExecutionLease.class);
        Mockito.when(context.getExecutionPolicy())
                .thenReturn(new TaskExecutionPolicy(ignored -> true, lease));

        try (MockedConstruction<DefaultErrorSinkWriter> writers =
                        Mockito.mockConstruction(DefaultErrorSinkWriter.class);
                ErrorSinkRowWriter<SeaTunnelRow> writer =
                        ErrorSinkWriterFactory.create(config, location, context, null, null)) {
            assertTrue(writer instanceof SynchronizedErrorSinkRowWriter);
            Mockito.verify(writers.constructed().get(0)).open(lease);
            writer.flush(37L);
            Mockito.verify(writers.constructed().get(0)).flush(37L);
        }
    }

    @Test
    public void testValidateSupportedErrorSinkLifecycleAllowsSimpleSink() {
        assertDoesNotThrow(
                () ->
                        DefaultErrorSinkWriter.validateSupportedErrorSinkLifecycle(
                                "simple", new TestSink(false, false, false)));
    }

    @Test
    public void testValidateSupportedErrorSinkLifecycleRejectsStatefulSink() {
        RuntimeException ex =
                assertThrows(
                        RuntimeException.class,
                        () ->
                                DefaultErrorSinkWriter.validateSupportedErrorSinkLifecycle(
                                        "stateful", new TestSink(true, false, false)));

        assertTrue(ex.getMessage().contains("writer state serializer"));
    }

    @Test
    public void testValidateSupportedErrorSinkLifecycleRejectsCommittingSink() {
        RuntimeException ex =
                assertThrows(
                        RuntimeException.class,
                        () ->
                                DefaultErrorSinkWriter.validateSupportedErrorSinkLifecycle(
                                        "committing", new TestSink(false, true, true)));

        assertTrue(ex.getMessage().contains("commit info serializer"));
        assertTrue(ex.getMessage().contains("committer"));
        assertTrue(ex.getMessage().contains("aggregated commit info serializer"));
        assertTrue(ex.getMessage().contains("aggregated committer"));
    }

    @Test
    public void testErrorSinkWriterContextRetainsRegisteredFlushAction() throws Exception {
        Class<?> contextClass =
                Class.forName(DefaultErrorSinkWriter.class.getName() + "$SimpleWriterContext");
        Constructor<?> constructor =
                Arrays.stream(contextClass.getDeclaredConstructors())
                        .filter(candidate -> candidate.getParameterCount() == 3)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("SimpleWriterContext constructor"));
        constructor.setAccessible(true);
        SinkWriter.Context context = (SinkWriter.Context) constructor.newInstance(null, null, 0);
        AtomicInteger flushes = new AtomicInteger();
        RunnableWithException flushAction = flushes::incrementAndGet;

        context.registerFlushAction(flushAction);

        assertTrue(context.getFlushAction() == flushAction);
        context.getFlushAction().run();
        assertTrue(flushes.get() == 1);
    }

    @Test
    public void testFlushWithCheckpointUsesCheckpointAwarePrepareCommit() throws Exception {
        Class<?> contextClass =
                Class.forName(DefaultErrorSinkWriter.class.getName() + "$SimpleWriterContext");
        Constructor<?> constructor =
                Arrays.stream(contextClass.getDeclaredConstructors())
                        .filter(candidate -> candidate.getParameterCount() == 3)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("SimpleWriterContext constructor"));
        constructor.setAccessible(true);
        SinkWriter.Context context = (SinkWriter.Context) constructor.newInstance(null, null, 0);
        AtomicInteger flushes = new AtomicInteger();
        context.registerFlushAction(flushes::incrementAndGet);

        CountingWriter sinkWriter = new CountingWriter();
        DefaultErrorSinkWriter<SeaTunnelRow> writer =
                new DefaultErrorSinkWriter<>(
                        StageErrorConfig.builder().mode(ErrorHandlerMode.ROUTE).build(),
                        ErrorSinkConfig.empty(),
                        1L,
                        0,
                        null);
        setField(writer, "initialized", true);
        setField(writer, "writer", sinkWriter);
        setField(writer, "writerLock", new Object());
        setField(writer, "writerContext", context);
        setField(writer, "pendingRows", new AtomicInteger(0));

        writer.flush(37L);

        assertEquals(1, flushes.get());
        assertEquals(0, sinkWriter.noArgPrepareCommits.get());
        assertEquals(1, sinkWriter.checkpointPrepareCommits.get());
        assertEquals(37L, sinkWriter.lastCheckpointId);

        writer.open(
                () -> {
                    throw new CancellationException("Lost task ownership");
                });
        assertThrows(CancellationException.class, () -> writer.flush(38L));
        assertEquals(1, flushes.get());
        assertEquals(1, sinkWriter.checkpointPrepareCommits.get());
    }

    @Test
    @Timeout(3)
    public void testBlockPolicyFailsWhenWorkerFailedWhileQueueIsFull() throws Exception {
        StageErrorConfig config =
                StageErrorConfig.builder()
                        .mode(ErrorHandlerMode.ROUTE)
                        .queueOverflowPolicy(QueueOverflowPolicy.BLOCK)
                        .queueCapacity(1)
                        .build();
        DefaultErrorSinkWriter<SeaTunnelRow> writer =
                new DefaultErrorSinkWriter<>(config, ErrorSinkConfig.empty(), 1L, 0, null);
        ArrayBlockingQueue<SeaTunnelRow> queue = new ArrayBlockingQueue<>(1);
        queue.put(new SeaTunnelRow(new Object[] {"queued"}));

        setField(writer, "initialized", true);
        setField(writer, "queue", queue);
        setField(writer, "pendingRows", new AtomicInteger(0));
        setField(writer, "errorRowType", errorRowType());
        Thread workerFailurePublisher =
                new Thread(
                        () -> {
                            try {
                                Thread.sleep(200L);
                                setField(writer, "workerFailure", new IOException("worker failed"));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        workerFailurePublisher.start();

        Exception ex =
                assertThrows(
                        Exception.class,
                        () ->
                                writer.write(
                                        new RowErrorContext("SINK", "SINK", "Jdbc", "table"),
                                        new SeaTunnelRow(new Object[] {1}),
                                        new RuntimeException("row error")));
        workerFailurePublisher.join(1000L);

        assertTrue(ex.getMessage().contains("worker failed"));
    }

    @Test
    @Timeout(3)
    public void testCloseWaitsForWorkerWhenCloserIsInterrupted() throws Exception {
        DefaultErrorSinkWriter<SeaTunnelRow> writer =
                new DefaultErrorSinkWriter<>(
                        StageErrorConfig.builder().mode(ErrorHandlerMode.ROUTE).build(),
                        ErrorSinkConfig.empty(),
                        1L,
                        0,
                        null);
        CountingWriter sinkWriter = new CountingWriter();
        CountDownLatch workerInterrupted = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        CountDownLatch closeFinished = new CountDownLatch(1);
        AtomicBoolean closerInterruptedAfterClose = new AtomicBoolean();
        AtomicReference<Throwable> closeFailure = new AtomicReference<>();
        Thread worker =
                new Thread(
                        () -> {
                            try {
                                new CountDownLatch(1).await();
                            } catch (InterruptedException ignored) {
                                workerInterrupted.countDown();
                                boolean interrupted = false;
                                while (true) {
                                    try {
                                        releaseWorker.await();
                                        break;
                                    } catch (InterruptedException e) {
                                        interrupted = true;
                                    }
                                }
                                if (interrupted) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                        },
                        "error-sink-worker-test");
        worker.start();

        setField(writer, "writer", sinkWriter);
        setField(writer, "workerThread", worker);
        Thread closer =
                new Thread(
                        () -> {
                            try {
                                Thread.currentThread().interrupt();
                                writer.close();
                                closerInterruptedAfterClose.set(
                                        Thread.currentThread().isInterrupted());
                            } catch (Throwable t) {
                                closeFailure.set(t);
                            } finally {
                                closeFinished.countDown();
                            }
                        },
                        "error-sink-closer-test");
        closer.start();

        assertTrue(workerInterrupted.await(1, TimeUnit.SECONDS));
        assertFalse(closeFinished.await(100, TimeUnit.MILLISECONDS));
        releaseWorker.countDown();
        assertTrue(closeFinished.await(1, TimeUnit.SECONDS));
        closer.join(1000L);
        worker.join(1000L);

        assertNull(closeFailure.get());
        assertTrue(closerInterruptedAfterClose.get());
        assertEquals(1, sinkWriter.closes.get());
    }

    private static SeaTunnelRowType errorRowType() {
        return new SeaTunnelRowType(
                new String[] {
                    "error_stage",
                    "plugin_type",
                    "plugin_name",
                    "source_table_path",
                    "job_id",
                    "error_message",
                    "exception_class",
                    "stacktrace",
                    "original_data",
                    "occur_time"
                },
                new SeaTunnelDataType[] {
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.LONG_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    LocalTimeType.LOCAL_DATE_TIME_TYPE
                });
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static class TestSink implements SeaTunnelSink<SeaTunnelRow, String, String, String> {

        private final boolean writerStateful;
        private final boolean committing;
        private final boolean aggregatedCommitting;

        private TestSink(boolean writerStateful, boolean committing, boolean aggregatedCommitting) {
            this.writerStateful = writerStateful;
            this.committing = committing;
            this.aggregatedCommitting = aggregatedCommitting;
        }

        @Override
        public String getPluginName() {
            return "Test";
        }

        @Override
        public SinkWriter<SeaTunnelRow, String, String> createWriter(SinkWriter.Context context) {
            return new NoopWriter();
        }

        @Override
        public Optional<Serializer<String>> getWriterStateSerializer() {
            return writerStateful ? Optional.of(new NoopSerializer()) : Optional.empty();
        }

        @Override
        public Optional<SinkCommitter<String>> createCommitter() {
            return committing ? Optional.of(new NoopCommitter()) : Optional.empty();
        }

        @Override
        public Optional<Serializer<String>> getCommitInfoSerializer() {
            return committing ? Optional.of(new NoopSerializer()) : Optional.empty();
        }

        @Override
        public Optional<SinkAggregatedCommitter<String, String>> createAggregatedCommitter() {
            return aggregatedCommitting
                    ? Optional.of(new NoopAggregatedCommitter())
                    : Optional.empty();
        }

        @Override
        public Optional<Serializer<String>> getAggregatedCommitInfoSerializer() {
            return aggregatedCommitting ? Optional.of(new NoopSerializer()) : Optional.empty();
        }
    }

    private static class NoopSerializer implements Serializer<String> {

        @Override
        public byte[] serialize(String obj) {
            return new byte[0];
        }

        @Override
        public String deserialize(byte[] serialized) {
            return "";
        }
    }

    private static class NoopWriter implements SinkWriter<SeaTunnelRow, String, String> {

        @Override
        public void write(SeaTunnelRow element) {}

        @Override
        public Optional<String> prepareCommit() {
            return Optional.empty();
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {}
    }

    private static class CountingWriter extends NoopWriter {

        private final AtomicInteger closes = new AtomicInteger();
        private final AtomicInteger noArgPrepareCommits = new AtomicInteger();
        private final AtomicInteger checkpointPrepareCommits = new AtomicInteger();
        private long lastCheckpointId = -1L;

        @Override
        public Optional<String> prepareCommit() {
            noArgPrepareCommits.incrementAndGet();
            return Optional.empty();
        }

        @Override
        public Optional<String> prepareCommit(long checkpointId) {
            checkpointPrepareCommits.incrementAndGet();
            lastCheckpointId = checkpointId;
            return Optional.empty();
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }
    }

    private static class NoopCommitter implements SinkCommitter<String> {

        @Override
        public List<String> commit(List<String> commitInfos) {
            return Collections.emptyList();
        }

        @Override
        public void abort(List<String> commitInfos) {}
    }

    private static class NoopAggregatedCommitter
            implements SinkAggregatedCommitter<String, String> {

        @Override
        public List<String> commit(List<String> aggregatedCommitInfo) {
            return Collections.emptyList();
        }

        @Override
        public String combine(List<String> commitInfos) {
            return "";
        }

        @Override
        public void abort(List<String> aggregatedCommitInfo) {}

        @Override
        public void close() throws IOException {}
    }
}
