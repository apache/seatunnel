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

package org.apache.seatunnel.e2e.connector.easysearch;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.easysearch.client.EasysearchClient;
import org.apache.seatunnel.connectors.seatunnel.easysearch.dto.source.IndexDocsCount;
import org.apache.seatunnel.connectors.seatunnel.easysearch.dto.source.ScrollResult;
import org.apache.seatunnel.connectors.seatunnel.easysearch.source.EasysearchSource;
import org.apache.seatunnel.connectors.seatunnel.easysearch.source.EasysearchSourceReader;
import org.apache.seatunnel.connectors.seatunnel.easysearch.source.EasysearchSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.easysearch.source.EasysearchSourceState;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class EasysearchCheckpointCoordinatorTest {

    @Test
    public void restoreFromC1PreservesOwnershipAfterPartialDeliveryFailure() throws Exception {
        ReadonlyConfig pluginConfig =
                ReadonlyConfig.fromMap(Collections.singletonMap("index", "*"));
        CatalogTable table = testTable();
        EasysearchSource source =
                new EasysearchSource(pluginConfig, Collections.singletonList("c_int"), table);
        Serializer<EasysearchSourceSplit> splitSerializer = source.getSplitSerializer();

        EasysearchClient client = mockScrollClient();
        Mockito.when(client.getIndexDocsCount("*"))
                .thenReturn(
                        Arrays.asList(
                                indexCount("idx-a", 1L),
                                indexCount("idx-b", 2L),
                                indexCount("idx-c", 3L)));

        try (MockedStatic<EasysearchClient> factory = Mockito.mockStatic(EasysearchClient.class)) {
            factory.when(() -> EasysearchClient.createInstance(pluginConfig)).thenReturn(client);

            // Attempt 1: assign [idx-a, idx-c] -> reader 0 and [idx-b] -> reader 1, finish idx-a
            // before C1, then snapshot enumerator and serialized reader queues at C1.
            TaskHarness harness1 =
                    new TaskHarness(
                            pluginConfig, table.getSeaTunnelRowType(), source, splitSerializer);
            SourceSplitEnumeratorTask<EasysearchSourceSplit> task1 = harness1.newStartedTask(1L);
            task1.restoreState(Collections.emptyList());
            task1.receivedReader(harness1.reader0, harness1.address);
            task1.receivedReader(harness1.reader1, harness1.address);
            driveUntilAssigned(task1, harness1, 3);

            Assertions.assertEquals(
                    Arrays.asList("idx-a", "idx-c"), harness1.readerQueuedIndices(0, 1L));
            Assertions.assertEquals(
                    Collections.singletonList("idx-b"), harness1.readerQueuedIndices(1, 1L));

            harness1.pollNextSplit(0);
            Assertions.assertEquals(
                    Collections.singletonList("idx-c"), harness1.readerQueuedIndices(0, 1L));

            task1.triggerBarrier(
                    new CheckpointBarrier(
                            1L, System.currentTimeMillis(), CheckpointType.CHECKPOINT_TYPE));
            List<ActionSubtaskState> retainedC1States = harness1.checkpointStates(1L);
            Assertions.assertNotNull(retainedC1States);

            List<byte[]> c1Reader0Bytes = harness1.snapshotSerializedReaderQueue(0, 1L);
            List<byte[]> c1Reader1Bytes = harness1.snapshotSerializedReaderQueue(1, 1L);

            // Attempt 2 (retry from C1): reader 0 receives its C1 unread queue, then reader 1 fails
            // delivery before completing retry.
            TaskHarness harness2 =
                    new TaskHarness(
                            pluginConfig, table.getSeaTunnelRowType(), source, splitSerializer);
            harness2.failOnReaderDelivery(1);
            SourceSplitEnumeratorTask<EasysearchSourceSplit> task2 = harness2.newStartedTask(2L);
            task2.restoreState(retainedC1States);
            task2.addSplitsBack(harness2.deserializeSplits(c1Reader0Bytes), 0);
            task2.addSplitsBack(harness2.deserializeSplits(c1Reader1Bytes), 1);
            task2.receivedReader(harness2.reader0, harness2.address);
            Assertions.assertEquals(
                    Collections.singletonList("idx-c"), harness2.readerQueuedIndices(0, 2L));

            RuntimeException failure =
                    Assertions.assertThrows(
                            RuntimeException.class,
                            () -> task2.receivedReader(harness2.reader1, harness2.address));
            Assertions.assertTrue(failure.getMessage().contains("reader 1 delivery failure"));
            Assertions.assertTrue(harness2.readerQueuedIndices(1, 2L).isEmpty());

            // Attempt 3 (retry from C1): restore enumerator and serialized C1 reader queues;
            // finished
            // idx-a stays omitted and unread ownership matches C1.
            TaskHarness harness3 =
                    new TaskHarness(
                            pluginConfig, table.getSeaTunnelRowType(), source, splitSerializer);
            SourceSplitEnumeratorTask<EasysearchSourceSplit> task3 = harness3.newStartedTask(3L);
            task3.restoreState(retainedC1States);
            task3.addSplitsBack(harness3.deserializeSplits(c1Reader0Bytes), 0);
            task3.addSplitsBack(harness3.deserializeSplits(c1Reader1Bytes), 1);
            task3.receivedReader(harness3.reader0, harness3.address);
            task3.receivedReader(harness3.reader1, harness3.address);
            driveUntilAssigned(task3, harness3, 2);

            Assertions.assertEquals(
                    Collections.singletonList("idx-c"), harness3.readerQueuedIndices(0, 2L));
            Assertions.assertEquals(
                    Collections.singletonList("idx-b"), harness3.readerQueuedIndices(1, 2L));

            task3.triggerBarrier(
                    new CheckpointBarrier(
                            2L, System.currentTimeMillis(), CheckpointType.CHECKPOINT_TYPE));
            EasysearchSourceState finalState =
                    source.getEnumeratorStateSerializer()
                            .deserialize(harness3.checkpointStates(2L).get(0).getState().get(0));
            Assertions.assertTrue(finalState.getPendingSplit().isEmpty());
        }
    }

    @Test
    public void restoreFromPreDiscoveryC1RecoversAfterPartialDeliveryFailure() throws Exception {
        ReadonlyConfig pluginConfig =
                ReadonlyConfig.fromMap(Collections.singletonMap("index", "*"));
        CatalogTable table = testTable();
        EasysearchSource source =
                new EasysearchSource(pluginConfig, Collections.singletonList("c_int"), table);
        Serializer<EasysearchSourceSplit> splitSerializer = source.getSplitSerializer();

        CountDownLatch discoveryStarted = new CountDownLatch(1);
        CountDownLatch releaseDiscovery = new CountDownLatch(1);
        AtomicInteger discoveryCalls = new AtomicInteger(0);
        EasysearchClient client = mockScrollClient();
        Mockito.when(client.getIndexDocsCount("*"))
                .thenAnswer(
                        invocation -> {
                            if (discoveryCalls.getAndIncrement() == 0) {
                                discoveryStarted.countDown();
                                if (!releaseDiscovery.await(5, TimeUnit.SECONDS)) {
                                    throw new AssertionError("Timed out releasing discovery");
                                }
                            }
                            return Arrays.asList(indexCount("idx-a", 1L), indexCount("idx-b", 2L));
                        });

        try (MockedStatic<EasysearchClient> factory = Mockito.mockStatic(EasysearchClient.class)) {
            factory.when(() -> EasysearchClient.createInstance(pluginConfig)).thenReturn(client);

            // Attempt 1: complete C1 while discovery is blocked (readers hold empty C1 queues),
            // then unblock discovery and fail assigning reader 1.
            TaskHarness harness1 =
                    new TaskHarness(
                            pluginConfig, table.getSeaTunnelRowType(), source, splitSerializer);
            harness1.failOnReaderDelivery(1);
            SourceSplitEnumeratorTask<EasysearchSourceSplit> task1 = harness1.newStartedTask(1L);
            task1.restoreState(Collections.emptyList());
            task1.receivedReader(harness1.reader0, harness1.address);
            task1.receivedReader(harness1.reader1, harness1.address);

            ExecutorService executor = Executors.newSingleThreadExecutor();
            List<ActionSubtaskState> retainedC1States;
            List<byte[]> c1Reader0Bytes;
            List<byte[]> c1Reader1Bytes;
            try {
                Future<Throwable> runResult =
                        executor.submit(
                                () -> {
                                    try {
                                        for (int i = 0; i < 20; i++) {
                                            task1.call();
                                        }
                                        return null;
                                    } catch (Throwable t) {
                                        return t;
                                    }
                                });
                Assertions.assertTrue(discoveryStarted.await(5, TimeUnit.SECONDS));

                task1.triggerBarrier(
                        new CheckpointBarrier(
                                1L, System.currentTimeMillis(), CheckpointType.CHECKPOINT_TYPE));
                retainedC1States = harness1.checkpointStates(1L);
                Assertions.assertNotNull(retainedC1States);
                c1Reader0Bytes = harness1.snapshotSerializedReaderQueue(0, 1L);
                c1Reader1Bytes = harness1.snapshotSerializedReaderQueue(1, 1L);
                Assertions.assertTrue(c1Reader0Bytes.isEmpty());
                Assertions.assertTrue(c1Reader1Bytes.isEmpty());

                releaseDiscovery.countDown();
                Throwable thrown = runResult.get(5, TimeUnit.SECONDS);
                Assertions.assertNotNull(thrown);
                Assertions.assertTrue(thrown.getMessage().contains("reader 1 delivery failure"));
                Assertions.assertEquals(
                        Collections.singletonList("idx-a"), harness1.readerQueuedIndices(0, 1L));
                Assertions.assertTrue(harness1.readerQueuedIndices(1, 1L).isEmpty());
            } finally {
                executor.shutdownNow();
            }

            // Attempt 2 (retry from C1): restore enumerator and empty C1 reader queues, then
            // complete discovery and deliver both splits cleanly.
            TaskHarness harness2 =
                    new TaskHarness(
                            pluginConfig, table.getSeaTunnelRowType(), source, splitSerializer);
            SourceSplitEnumeratorTask<EasysearchSourceSplit> task2 = harness2.newStartedTask(2L);
            task2.restoreState(retainedC1States);
            task2.addSplitsBack(harness2.deserializeSplits(c1Reader0Bytes), 0);
            task2.addSplitsBack(harness2.deserializeSplits(c1Reader1Bytes), 1);
            task2.receivedReader(harness2.reader0, harness2.address);
            task2.receivedReader(harness2.reader1, harness2.address);
            driveUntilAssigned(task2, harness2, 2);

            Assertions.assertEquals(
                    Collections.singletonList("idx-a"), harness2.readerQueuedIndices(0, 2L));
            Assertions.assertEquals(
                    Collections.singletonList("idx-b"), harness2.readerQueuedIndices(1, 2L));
        }
    }

    private static EasysearchClient mockScrollClient() {
        EasysearchClient client = Mockito.mock(EasysearchClient.class);
        ScrollResult emptyScroll = new ScrollResult();
        emptyScroll.setDocs(Collections.emptyList());
        Mockito.when(
                        client.searchByScroll(
                                Mockito.anyString(),
                                Mockito.anyList(),
                                Mockito.anyMap(),
                                Mockito.anyString(),
                                Mockito.anyInt()))
                .thenReturn(emptyScroll);
        return client;
    }

    private static void driveUntilAssigned(
            SourceSplitEnumeratorTask<EasysearchSourceSplit> task,
            TaskHarness harness,
            int expectedTotal)
            throws Exception {
        for (int i = 0; i < 20 && harness.totalAssignedCount() < expectedTotal; i++) {
            task.call();
        }
        Assertions.assertEquals(expectedTotal, harness.totalAssignedCount());
    }

    private static IndexDocsCount indexCount(String index, long docs) {
        IndexDocsCount count = new IndexDocsCount();
        count.setIndex(index);
        count.setDocsCount(docs);
        return count;
    }

    private static CatalogTable testTable() {
        return CatalogTable.of(
                TableIdentifier.of("default", "db", "tbl"),
                TableSchema.builder().build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }

    private static final class TaskHarness {
        private final EasysearchSource source;
        private final Serializer<EasysearchSourceSplit> splitSerializer;
        private final EasysearchSourceReader[] readerInstances;
        private final TaskLocation enumeratorLocation =
                new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 0);
        private final TaskLocation reader0 =
                new TaskLocation(new TaskGroupLocation(1L, 1, 2), 2, 0);
        private final TaskLocation reader1 =
                new TaskLocation(new TaskGroupLocation(1L, 1, 3), 2, 1);
        private final Address address = Address.createUnresolvedAddress("localhost", 5701);
        private final Map<Long, List<ActionSubtaskState>> ackedStates = new HashMap<>();
        private final Map<Integer, List<List<byte[]>>> assignedSplitBytes = new HashMap<>();
        private int failingReader = -1;

        private TaskHarness(
                ReadonlyConfig pluginConfig,
                SeaTunnelRowType rowType,
                EasysearchSource source,
                Serializer<EasysearchSourceSplit> splitSerializer) {
            this.source = source;
            this.splitSerializer = splitSerializer;
            this.readerInstances =
                    new EasysearchSourceReader[] {
                        new EasysearchSourceReader(
                                Mockito.mock(SourceReader.Context.class), pluginConfig, rowType),
                        new EasysearchSourceReader(
                                Mockito.mock(SourceReader.Context.class), pluginConfig, rowType)
                    };
            for (EasysearchSourceReader reader : readerInstances) {
                reader.open();
            }
        }

        private void failOnReaderDelivery(int subtaskIndex) {
            this.failingReader = subtaskIndex;
        }

        private SourceSplitEnumeratorTask<EasysearchSourceSplit> newStartedTask(long jobId)
                throws Exception {
            SourceAction<?, EasysearchSourceSplit, EasysearchSourceState> action =
                    new SourceAction<>(
                            1L, "Easysearch", source, new HashSet<>(), Collections.emptySet());
            action.setParallelism(2);

            SourceSplitEnumeratorTask<EasysearchSourceSplit> task =
                    new SourceSplitEnumeratorTask<>(jobId, enumeratorLocation, action);
            TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
            Mockito.when(context.getOrCreateMetricsContext(Mockito.any())).thenReturn(null);
            Mockito.when(context.getTaskExecutionService())
                    .thenReturn(Mockito.mock(TaskExecutionService.class));
            Mockito.when(context.sendToMaster(Mockito.any()))
                    .thenAnswer(
                            invocation -> {
                                Operation op = invocation.getArgument(0);
                                if (op instanceof TaskAcknowledgeOperation) {
                                    TaskAcknowledgeOperation ack = (TaskAcknowledgeOperation) op;
                                    ackedStates.put(ack.getBarrier().getId(), ack.getStates());
                                }
                                return completedFuture();
                            });
            Mockito.when(context.sendToMember(Mockito.any(), Mockito.any()))
                    .thenAnswer(
                            invocation -> {
                                Operation op = invocation.getArgument(0);
                                if (op instanceof AssignSplitOperation) {
                                    AssignSplitOperation<?> assignOp = (AssignSplitOperation<?>) op;
                                    int subtaskIndex = extractTaskID(assignOp).getTaskIndex();
                                    List<byte[]> splitBytes = extractSplits(assignOp);
                                    if (!splitBytes.isEmpty()) {
                                        if (subtaskIndex == failingReader) {
                                            throw new RuntimeException(
                                                    "Simulated reader "
                                                            + subtaskIndex
                                                            + " delivery failure");
                                        }
                                        readerInstances[subtaskIndex].addSplits(
                                                deserializeSplits(splitBytes));
                                        assignedSplitBytes
                                                .computeIfAbsent(
                                                        subtaskIndex, ignored -> new ArrayList<>())
                                                .add(splitBytes);
                                    }
                                }
                                return completedFuture();
                            });

            task.setTaskExecutionContext(context);
            task.init();
            task.startCall();
            return task;
        }

        private List<ActionSubtaskState> checkpointStates(long checkpointId) {
            return ackedStates.get(checkpointId);
        }

        private void pollNextSplit(int subtaskIndex) throws Exception {
            @SuppressWarnings("unchecked")
            Collector<SeaTunnelRow> collector = Mockito.mock(Collector.class);
            Mockito.when(collector.getCheckpointLock()).thenReturn(new Object());
            readerInstances[subtaskIndex].pollNext(collector);
        }

        private List<byte[]> snapshotSerializedReaderQueue(int subtaskIndex, long checkpointId)
                throws Exception {
            List<EasysearchSourceSplit> queued =
                    readerInstances[subtaskIndex].snapshotState(checkpointId);
            List<byte[]> serialized = new ArrayList<>(queued.size());
            for (EasysearchSourceSplit split : queued) {
                serialized.add(splitSerializer.serialize(split));
            }
            return serialized;
        }

        private List<EasysearchSourceSplit> deserializeSplits(List<byte[]> splitBytes)
                throws Exception {
            List<EasysearchSourceSplit> result = new ArrayList<>(splitBytes.size());
            for (byte[] bytes : splitBytes) {
                result.add(splitSerializer.deserialize(bytes));
            }
            return result;
        }

        private List<String> readerQueuedIndices(int subtaskIndex, long checkpointId)
                throws Exception {
            List<String> indices = new ArrayList<>();
            for (EasysearchSourceSplit split :
                    readerInstances[subtaskIndex].snapshotState(checkpointId)) {
                indices.add(split.getSourceIndexInfo().getIndex());
            }
            return indices;
        }

        private int totalAssignedCount() {
            int total = 0;
            for (List<List<byte[]>> batches : assignedSplitBytes.values()) {
                for (List<byte[]> batch : batches) {
                    total += batch.size();
                }
            }
            return total;
        }

        @SuppressWarnings("unchecked")
        private static InvocationFuture<Object> completedFuture() {
            InvocationFuture<Object> future = Mockito.mock(InvocationFuture.class);
            Mockito.when(future.join()).thenReturn(null);
            Mockito.when(future.isDone()).thenReturn(true);
            return future;
        }

        @SuppressWarnings("unchecked")
        private static List<byte[]> extractSplits(AssignSplitOperation<?> op) throws Exception {
            Field field = AssignSplitOperation.class.getDeclaredField("splits");
            field.setAccessible(true);
            return (List<byte[]>) field.get(op);
        }

        private static TaskLocation extractTaskID(AssignSplitOperation<?> op) throws Exception {
            Field field = AssignSplitOperation.class.getDeclaredField("taskID");
            field.setAccessible(true);
            return (TaskLocation) field.get(op);
        }
    }
}
