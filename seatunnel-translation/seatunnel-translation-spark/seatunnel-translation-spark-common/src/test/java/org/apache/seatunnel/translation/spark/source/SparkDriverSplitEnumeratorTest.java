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

package org.apache.seatunnel.translation.spark.source;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitSource;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

class SparkDriverSplitEnumeratorTest {

    @Test
    void shouldEnumeratePushSplitsOnceSkipEmptySubtasksAndCloseEnumerator() throws Exception {
        AtomicInteger enumeratorCreations = new AtomicInteger();
        AtomicBoolean closed = new AtomicBoolean();
        List<String> registeredOrder = new ArrayList<>();

        TestSource source =
                new TestSource(
                        Boundedness.BOUNDED,
                        context -> {
                            enumeratorCreations.incrementAndGet();
                            return new BaseTestEnumerator(context) {
                                @Override
                                public void registerReader(int subtaskId) {
                                    registeredOrder.add(String.valueOf(subtaskId));
                                }

                                @Override
                                public void run() {
                                    context.assignSplit(0, new TextSplit("s0"));
                                    context.assignSplit(2, new TextSplit("s2"));
                                    for (int i = 0; i < context.currentParallelism(); i++) {
                                        context.signalNoMoreSplits(i);
                                    }
                                }

                                @Override
                                public void handleSplitRequest(int subtaskId) {
                                    throw new IllegalStateException(
                                            "Push enumerator must not receive handleSplitRequest");
                                }

                                @Override
                                public void close() {
                                    closed.set(true);
                                }
                            };
                        });

        Optional<List<SparkDriverSplitEnumerator.AssignedSplitPartition>> enumerated =
                SparkDriverSplitEnumerator.enumerate(source, 4, "job-push");
        Assertions.assertTrue(enumerated.isPresent());
        List<SparkDriverSplitEnumerator.AssignedSplitPartition> partitions = enumerated.get();

        Assertions.assertEquals(1, enumeratorCreations.get());
        Assertions.assertTrue(closed.get());
        Assertions.assertEquals(Arrays.asList("0", "1", "2", "3"), registeredOrder);
        Assertions.assertEquals(2, partitions.size());
        Assertions.assertEquals(0, partitions.get(0).getSubtaskId());
        Assertions.assertEquals(2, partitions.get(1).getSubtaskId());
        Assertions.assertEquals(
                "s0",
                source.getSplitSerializer()
                        .deserialize(partitions.get(0).getSerializedSplits().get(0))
                        .splitId());
        Assertions.assertEquals(
                "s2",
                source.getSplitSerializer()
                        .deserialize(partitions.get(1).getSerializedSplits().get(0))
                        .splitId());
    }

    @Test
    void shouldDrainPullBasedBoundedEnumeratorWithoutRpc() throws Exception {
        Queue<TextSplit> pending =
                new ArrayDeque<>(
                        Arrays.asList(
                                new TextSplit("p0"),
                                new TextSplit("p1"),
                                new TextSplit("p2"),
                                new TextSplit("p3"),
                                new TextSplit("p4")));

        TestSource source =
                new TestSource(
                        Boundedness.BOUNDED,
                        context ->
                                new BaseTestEnumerator(context) {
                                    @Override
                                    public int currentUnassignedSplitSize() {
                                        return pending.size();
                                    }

                                    @Override
                                    public void handleSplitRequest(int subtaskId) {
                                        TextSplit next = pending.poll();
                                        if (next != null) {
                                            context.assignSplit(subtaskId, next);
                                        } else {
                                            context.signalNoMoreSplits(subtaskId);
                                        }
                                    }
                                });

        Optional<List<SparkDriverSplitEnumerator.AssignedSplitPartition>> enumerated =
                SparkDriverSplitEnumerator.enumerate(source, 2, "job-pull");
        Assertions.assertTrue(enumerated.isPresent());
        List<SparkDriverSplitEnumerator.AssignedSplitPartition> partitions = enumerated.get();

        Assertions.assertEquals(2, partitions.size());
        List<String> allIds = new ArrayList<>();
        for (SparkDriverSplitEnumerator.AssignedSplitPartition partition : partitions) {
            for (byte[] bytes : partition.getSerializedSplits()) {
                allIds.add(source.getSplitSerializer().deserialize(bytes).splitId());
            }
        }
        Collections.sort(allIds);
        Assertions.assertEquals(Arrays.asList("p0", "p1", "p2", "p3", "p4"), allIds);
    }

    @Test
    void shouldReturnEmptyAndCloseEnumeratorWhenNoMoreSplitsIsNotSignaled() {
        AtomicBoolean closed = new AtomicBoolean();
        TestSource source =
                new TestSource(
                        Boundedness.BOUNDED,
                        context ->
                                new BaseTestEnumerator(context) {
                                    @Override
                                    public void run() {
                                        Integer first =
                                                context.registeredReaders().iterator().next();
                                        context.assignSplit(first, new TextSplit("initial"));
                                    }

                                    @Override
                                    public void handleSplitRequest(int subtaskId) {
                                        throw new IllegalStateException(
                                                "Push enumerator must not be polled when pending count is zero");
                                    }

                                    @Override
                                    public void close() {
                                        closed.set(true);
                                    }
                                });

        Optional<List<SparkDriverSplitEnumerator.AssignedSplitPartition>> enumerated =
                SparkDriverSplitEnumerator.enumerate(source, 3, "job-incomplete");

        Assertions.assertFalse(enumerated.isPresent());
        Assertions.assertTrue(closed.get());
    }

    @Test
    void shouldCloseEnumeratorAndPreservePrimaryExceptionOnFailure() {
        AtomicBoolean closed = new AtomicBoolean();
        TestSource source =
                new TestSource(
                        Boundedness.BOUNDED,
                        context ->
                                new BaseTestEnumerator(context) {
                                    @Override
                                    public void run() {
                                        throw new IllegalStateException("enumeration failed");
                                    }

                                    @Override
                                    public void close() throws IOException {
                                        closed.set(true);
                                        throw new IOException("close failed");
                                    }
                                });

        RuntimeException thrown =
                Assertions.assertThrows(
                        RuntimeException.class,
                        () -> SparkDriverSplitEnumerator.enumerate(source, 2, "job-fail"));

        Assertions.assertTrue(closed.get());
        Assertions.assertNotNull(thrown.getCause());
        Assertions.assertEquals("enumeration failed", thrown.getCause().getMessage());
        Assertions.assertEquals(1, thrown.getCause().getSuppressed().length);
        Assertions.assertEquals("close failed", thrown.getCause().getSuppressed()[0].getMessage());
    }

    @Test
    void shouldReadAssignedSplitsOnExecutorWithoutCreatingEnumerator() throws Exception {
        AtomicInteger enumeratorCreations = new AtomicInteger();
        AtomicBoolean readerClosed = new AtomicBoolean();
        AtomicBoolean noMoreElementSignaled = new AtomicBoolean();

        TestSource source =
                new TestSource(
                        Boundedness.BOUNDED,
                        context -> {
                            enumeratorCreations.incrementAndGet();
                            return new BaseTestEnumerator(context) {
                                @Override
                                public void run() {
                                    context.assignSplit(
                                            0,
                                            Arrays.asList(
                                                    new TextSplit("row-a"),
                                                    new TextSplit("row-b")));
                                    context.signalNoMoreSplits(0);
                                    context.signalNoMoreSplits(1);
                                }
                            };
                        },
                        readerClosed);

        Optional<List<SparkDriverSplitEnumerator.AssignedSplitPartition>> enumerated =
                SparkDriverSplitEnumerator.enumerate(source, 2, "job-exec");
        Assertions.assertTrue(enumerated.isPresent());
        List<SparkDriverSplitEnumerator.AssignedSplitPartition> partitions = enumerated.get();
        Assertions.assertEquals(1, enumeratorCreations.get());
        Assertions.assertEquals(1, partitions.size());

        AssignedSplitsSource<SeaTunnelRow, TextSplit> assignedSource =
                new AssignedSplitsSource<>(
                        source,
                        partitions.get(0).getSerializedSplits(),
                        "job-exec",
                        partitions.get(0).getSubtaskId(),
                        () -> noMoreElementSignaled.set(true));

        List<String> collected = new ArrayList<>();
        assignedSource.open();
        assignedSource.run(
                new Collector<SeaTunnelRow>() {
                    private final Object lock = new Object();

                    @Override
                    public void collect(SeaTunnelRow record) {
                        collected.add((String) record.getField(0));
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return lock;
                    }
                });
        assignedSource.close();

        Assertions.assertEquals(1, enumeratorCreations.get());
        Assertions.assertEquals(Arrays.asList("row-a", "row-b"), collected);
        Assertions.assertTrue(noMoreElementSignaled.get());
        Assertions.assertTrue(readerClosed.get());
    }

    @Test
    void shouldCloseReaderOnceAndAttachSuppressedExceptionWhenOpenFails() throws Exception {
        AtomicInteger closeCalls = new AtomicInteger();
        SeaTunnelSource<SeaTunnelRow, TextSplit, Integer> failingOpenSource =
                new SeaTunnelSource<SeaTunnelRow, TextSplit, Integer>() {
                    @Override
                    public Boundedness getBoundedness() {
                        return Boundedness.BOUNDED;
                    }

                    @Override
                    public Serializer<TextSplit> getSplitSerializer() {
                        return new TextSplitSerializer();
                    }

                    @Override
                    public SourceReader<SeaTunnelRow, TextSplit> createReader(
                            SourceReader.Context readerContext) {
                        return new SourceReader<SeaTunnelRow, TextSplit>() {
                            @Override
                            public void open() throws Exception {
                                throw new IOException("reader open failed");
                            }

                            @Override
                            public void close() throws IOException {
                                closeCalls.incrementAndGet();
                                throw new IOException("reader close failed");
                            }

                            @Override
                            public void pollNext(Collector<SeaTunnelRow> output) {}

                            @Override
                            public List<TextSplit> snapshotState(long checkpointId) {
                                return Collections.emptyList();
                            }

                            @Override
                            public void addSplits(List<TextSplit> splits) {}

                            @Override
                            public void handleNoMoreSplits() {}

                            @Override
                            public void notifyCheckpointComplete(long checkpointId) {}
                        };
                    }

                    @Override
                    public SourceSplitEnumerator<TextSplit, Integer> createEnumerator(
                            SourceSplitEnumerator.Context<TextSplit> enumeratorContext) {
                        return new BaseTestEnumerator(enumeratorContext);
                    }

                    @Override
                    public SourceSplitEnumerator<TextSplit, Integer> restoreEnumerator(
                            SourceSplitEnumerator.Context<TextSplit> enumeratorContext,
                            Integer checkpointState) {
                        return new BaseTestEnumerator(enumeratorContext);
                    }

                    @Override
                    public String getPluginName() {
                        return "failing-open-source";
                    }
                };

        List<byte[]> serializedSplits =
                Collections.singletonList(
                        failingOpenSource.getSplitSerializer().serialize(new TextSplit("s0")));
        AssignedSplitsSource<SeaTunnelRow, TextSplit> assignedSource =
                new AssignedSplitsSource<>(
                        failingOpenSource, serializedSplits, "job-open-fail", 0, () -> {});

        IOException thrown = Assertions.assertThrows(IOException.class, assignedSource::open);

        Assertions.assertEquals("reader open failed", thrown.getMessage());
        Assertions.assertEquals(1, thrown.getSuppressed().length);
        Assertions.assertEquals("reader close failed", thrown.getSuppressed()[0].getMessage());
        Assertions.assertEquals(1, closeCalls.get());

        assignedSource.close();
        Assertions.assertEquals(1, closeCalls.get());
    }

    @Test
    void shouldEnumerateSingleSplitSourceOnceOnDriverAndSkipEmptySubtasks() throws Exception {
        AtomicBoolean readerClosed = new AtomicBoolean();
        AtomicBoolean noMoreElementSignaled = new AtomicBoolean();
        AbstractSingleSplitSource<SeaTunnelRow> singleSplitSource =
                new AbstractSingleSplitSource<SeaTunnelRow>() {
                    @Override
                    public Boundedness getBoundedness() {
                        return Boundedness.BOUNDED;
                    }

                    @Override
                    public AbstractSingleSplitReader<SeaTunnelRow> createReader(
                            SingleSplitReaderContext readerContext) {
                        return new AbstractSingleSplitReader<SeaTunnelRow>() {
                            @Override
                            public void open() {}

                            @Override
                            public void close() {
                                readerClosed.set(true);
                            }

                            @Override
                            public void internalPollNext(Collector<SeaTunnelRow> output) {
                                output.collect(new SeaTunnelRow(new Object[] {"single-split-row"}));
                                readerContext.signalNoMoreElement();
                            }
                        };
                    }

                    @Override
                    public String getPluginName() {
                        return "single-split-test-source";
                    }
                };

        Optional<List<SparkDriverSplitEnumerator.AssignedSplitPartition>> singleParallelismPlan =
                SparkDriverSplitEnumerator.enumerate(singleSplitSource, 1, "job-single-1");
        Assertions.assertTrue(singleParallelismPlan.isPresent());
        Assertions.assertEquals(1, singleParallelismPlan.get().size());
        Assertions.assertEquals(0, singleParallelismPlan.get().get(0).getSubtaskId());

        Optional<List<SparkDriverSplitEnumerator.AssignedSplitPartition>> multiParallelismPlan =
                SparkDriverSplitEnumerator.enumerate(singleSplitSource, 3, "job-single-3");
        Assertions.assertTrue(multiParallelismPlan.isPresent());
        Assertions.assertEquals(1, multiParallelismPlan.get().size());
        Assertions.assertEquals(0, multiParallelismPlan.get().get(0).getSubtaskId());

        AssignedSplitsSource<SeaTunnelRow, SingleSplit> assignedSource =
                new AssignedSplitsSource<>(
                        singleSplitSource,
                        multiParallelismPlan.get().get(0).getSerializedSplits(),
                        "job-single-3",
                        multiParallelismPlan.get().get(0).getSubtaskId(),
                        () -> noMoreElementSignaled.set(true));
        List<String> collected = new ArrayList<>();
        assignedSource.open();
        assignedSource.run(
                new Collector<SeaTunnelRow>() {
                    private final Object lock = new Object();

                    @Override
                    public void collect(SeaTunnelRow record) {
                        collected.add((String) record.getField(0));
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return lock;
                    }
                });
        assignedSource.close();

        Assertions.assertEquals(Collections.singletonList("single-split-row"), collected);
        Assertions.assertTrue(noMoreElementSignaled.get());
        Assertions.assertTrue(readerClosed.get());
    }

    @FunctionalInterface
    private interface EnumeratorFactory {
        SourceSplitEnumerator<TextSplit, Integer> create(
                SourceSplitEnumerator.Context<TextSplit> context);
    }

    private static final class TextSplit implements SourceSplit {
        private static final long serialVersionUID = 1L;
        private final String id;

        private TextSplit(String id) {
            this.id = id;
        }

        @Override
        public String splitId() {
            return id;
        }
    }

    private static final class TextSplitSerializer implements Serializer<TextSplit> {
        private static final long serialVersionUID = 1L;

        @Override
        public byte[] serialize(TextSplit obj) {
            return ("custom:" + obj.splitId()).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public TextSplit deserialize(byte[] serialized) {
            String text = new String(serialized, StandardCharsets.UTF_8);
            Assertions.assertTrue(text.startsWith("custom:"));
            return new TextSplit(text.substring("custom:".length()));
        }
    }

    private static class BaseTestEnumerator implements SourceSplitEnumerator<TextSplit, Integer> {
        protected final Context<TextSplit> context;

        private BaseTestEnumerator(Context<TextSplit> context) {
            this.context = context;
        }

        @Override
        public void open() {}

        @Override
        public void run() {}

        @Override
        public void close() throws IOException {}

        @Override
        public void addSplitsBack(List<TextSplit> splits, int subtaskId) {}

        @Override
        public int currentUnassignedSplitSize() {
            return 0;
        }

        @Override
        public void handleSplitRequest(int subtaskId) {}

        @Override
        public void registerReader(int subtaskId) {}

        @Override
        public Integer snapshotState(long checkpointId) {
            return 0;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
    }

    private static final class TestSource
            implements SeaTunnelSource<SeaTunnelRow, TextSplit, Integer> {

        private final Boundedness boundedness;
        private final transient EnumeratorFactory enumeratorFactory;
        private final transient AtomicBoolean readerClosed;

        private TestSource(Boundedness boundedness, EnumeratorFactory enumeratorFactory) {
            this(boundedness, enumeratorFactory, new AtomicBoolean());
        }

        private TestSource(
                Boundedness boundedness,
                EnumeratorFactory enumeratorFactory,
                AtomicBoolean readerClosed) {
            this.boundedness = boundedness;
            this.enumeratorFactory = enumeratorFactory;
            this.readerClosed = readerClosed;
        }

        @Override
        public Boundedness getBoundedness() {
            return boundedness;
        }

        @Override
        public Serializer<TextSplit> getSplitSerializer() {
            return new TextSplitSerializer();
        }

        @Override
        public SourceReader<SeaTunnelRow, TextSplit> createReader(
                SourceReader.Context readerContext) {
            return new SourceReader<SeaTunnelRow, TextSplit>() {
                private final Queue<TextSplit> splits = new ArrayDeque<>();
                private boolean noMoreSplits;

                @Override
                public void open() {}

                @Override
                public void close() {
                    readerClosed.set(true);
                }

                @Override
                public void pollNext(Collector<SeaTunnelRow> output) {
                    TextSplit split = splits.poll();
                    if (split != null) {
                        output.collect(new SeaTunnelRow(new Object[] {split.splitId()}));
                        return;
                    }
                    if (noMoreSplits) {
                        readerContext.signalNoMoreElement();
                    } else {
                        readerContext.sendSplitRequest();
                    }
                }

                @Override
                public List<TextSplit> snapshotState(long checkpointId) {
                    return new ArrayList<>(splits);
                }

                @Override
                public void addSplits(List<TextSplit> assigned) {
                    splits.addAll(assigned);
                }

                @Override
                public void handleNoMoreSplits() {
                    noMoreSplits = true;
                }

                @Override
                public void notifyCheckpointComplete(long checkpointId) {}
            };
        }

        @Override
        public SourceSplitEnumerator<TextSplit, Integer> createEnumerator(
                SourceSplitEnumerator.Context<TextSplit> enumeratorContext) {
            return enumeratorFactory.create(enumeratorContext);
        }

        @Override
        public SourceSplitEnumerator<TextSplit, Integer> restoreEnumerator(
                SourceSplitEnumerator.Context<TextSplit> enumeratorContext,
                Integer checkpointState) {
            return enumeratorFactory.create(enumeratorContext);
        }

        @Override
        public String getPluginName() {
            return "test-driver-source";
        }
    }
}
