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

package org.apache.seatunnel.e2e.connector.elasticsearch;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.client.EsRestClient;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.dto.source.IndexDocsCount;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.source.ElasticsearchSource;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.source.ElasticsearchSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.source.ElasticsearchSourceState;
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

public class ElasticsearchCheckpointCoordinatorTest {

    @Test
    public void restoreFromRetainedC1PreservesOwnershipAfterPartialFailureAndAbortedC2()
            throws Exception {
        ReadonlyConfig pluginConfig = createSourceConfig();
        ElasticsearchSource source = new ElasticsearchSource(pluginConfig);
        Serializer<ElasticsearchSourceSplit> splitSerializer = source.getSplitSerializer();

        EsRestClient client = Mockito.mock(EsRestClient.class);
        Mockito.when(client.getIndexDocsCount("idx-*"))
                .thenReturn(Arrays.asList(indexCount("idx-a", 1L), indexCount("idx-b", 2L)));

        try (MockedStatic<EsRestClient> factory = Mockito.mockStatic(EsRestClient.class)) {
            factory.when(() -> EsRestClient.createInstance(pluginConfig)).thenReturn(client);

            // Attempt 1: assign idx-a -> reader 0 and idx-b -> reader 1, then complete C1.
            TaskHarness harness1 = new TaskHarness(source, splitSerializer);
            SourceSplitEnumeratorTask<ElasticsearchSourceSplit> task1 = harness1.newStartedTask(1L);
            task1.restoreState(Collections.emptyList());
            task1.receivedReader(harness1.reader0, harness1.address);
            task1.receivedReader(harness1.reader1, harness1.address);
            driveUntilAssigned(task1, harness1, 2);

            Assertions.assertEquals(
                    Collections.singletonList("idx-a"), harness1.assignedIndices(0));
            Assertions.assertEquals(
                    Collections.singletonList("idx-b"), harness1.assignedIndices(1));

            task1.triggerBarrier(
                    new CheckpointBarrier(
                            1L, System.currentTimeMillis(), CheckpointType.CHECKPOINT_TYPE));
            List<ActionSubtaskState> retainedC1States = harness1.checkpointStates(1L);
            Assertions.assertNotNull(retainedC1States);

            List<ElasticsearchSourceSplit> c1Reader0Splits = harness1.deserializeAssignedSplits(0);
            List<ElasticsearchSourceSplit> c1Reader1Splits = harness1.deserializeAssignedSplits(1);

            // Attempt 2: restore C1; reader 0 succeeds, reader 1 fails, and C2 is aborted.
            TaskHarness harness2 = new TaskHarness(source, splitSerializer);
            harness2.failOnReaderDelivery(1);
            SourceSplitEnumeratorTask<ElasticsearchSourceSplit> task2 = harness2.newStartedTask(2L);
            task2.restoreState(retainedC1States);
            task2.addSplitsBack(c1Reader0Splits, 0);
            task2.addSplitsBack(c1Reader1Splits, 1);
            task2.receivedReader(harness2.reader0, harness2.address);
            Assertions.assertEquals(
                    Collections.singletonList("idx-a"), harness2.assignedIndices(0));

            RuntimeException failure =
                    Assertions.assertThrows(
                            RuntimeException.class,
                            () -> task2.receivedReader(harness2.reader1, harness2.address));
            Assertions.assertTrue(failure.getMessage().contains("reader 1 delivery failure"));
            Assertions.assertTrue(harness2.assignedIndices(1).isEmpty());
            Assertions.assertNull(harness2.checkpointStates(2L));

            // Attempt 3: restore strictly from coordinator-retained C1 and verify ownership.
            TaskHarness harness3 = new TaskHarness(source, splitSerializer);
            SourceSplitEnumeratorTask<ElasticsearchSourceSplit> task3 = harness3.newStartedTask(3L);
            task3.restoreState(retainedC1States);
            task3.addSplitsBack(c1Reader0Splits, 0);
            task3.addSplitsBack(c1Reader1Splits, 1);
            task3.receivedReader(harness3.reader0, harness3.address);
            task3.receivedReader(harness3.reader1, harness3.address);
            driveUntilAssigned(task3, harness3, 2);

            Assertions.assertEquals(
                    Collections.singletonList("idx-a"), harness3.assignedIndices(0));
            Assertions.assertEquals(
                    Collections.singletonList("idx-b"), harness3.assignedIndices(1));

            task3.triggerBarrier(
                    new CheckpointBarrier(
                            3L, System.currentTimeMillis(), CheckpointType.CHECKPOINT_TYPE));
            ElasticsearchSourceState finalState =
                    source.getEnumeratorStateSerializer()
                            .deserialize(harness3.checkpointStates(3L).get(0).getState().get(0));
            Assertions.assertTrue(finalState.getPendingSplit().isEmpty());
        }
    }

    @Test
    public void restoreFromPreDiscoveryC1RecoversAfterSecondReaderFailureAbortsC2()
            throws Exception {
        ReadonlyConfig pluginConfig = createSourceConfig();
        ElasticsearchSource source = new ElasticsearchSource(pluginConfig);
        Serializer<ElasticsearchSourceSplit> splitSerializer = source.getSplitSerializer();

        CountDownLatch discoveryStarted = new CountDownLatch(1);
        CountDownLatch releaseDiscovery = new CountDownLatch(1);
        AtomicInteger discoveryCalls = new AtomicInteger(0);
        EsRestClient client = Mockito.mock(EsRestClient.class);
        Mockito.when(client.getIndexDocsCount("idx-*"))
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

        try (MockedStatic<EsRestClient> factory = Mockito.mockStatic(EsRestClient.class)) {
            factory.when(() -> EsRestClient.createInstance(pluginConfig)).thenReturn(client);

            // Attempt 1: complete C1 while discovery is paused, then fail assigning reader 1.
            TaskHarness harness1 = new TaskHarness(source, splitSerializer);
            harness1.failOnReaderDelivery(1);
            SourceSplitEnumeratorTask<ElasticsearchSourceSplit> task1 = harness1.newStartedTask(1L);
            task1.restoreState(Collections.emptyList());
            task1.receivedReader(harness1.reader0, harness1.address);
            task1.receivedReader(harness1.reader1, harness1.address);

            ExecutorService executor = Executors.newSingleThreadExecutor();
            List<ActionSubtaskState> retainedC1States;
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

                releaseDiscovery.countDown();
                Throwable thrown = runResult.get(5, TimeUnit.SECONDS);
                Assertions.assertNotNull(thrown);
                Assertions.assertTrue(thrown.getMessage().contains("reader 1 delivery failure"));
                Assertions.assertEquals(
                        Collections.singletonList("idx-a"), harness1.assignedIndices(0));
                Assertions.assertTrue(harness1.assignedIndices(1).isEmpty());
                Assertions.assertNull(harness1.checkpointStates(2L));
            } finally {
                executor.shutdownNow();
            }

            // Attempt 2: restore from retained C1 and verify both splits reach their owners.
            TaskHarness harness2 = new TaskHarness(source, splitSerializer);
            SourceSplitEnumeratorTask<ElasticsearchSourceSplit> task2 = harness2.newStartedTask(2L);
            task2.restoreState(retainedC1States);
            task2.receivedReader(harness2.reader0, harness2.address);
            task2.receivedReader(harness2.reader1, harness2.address);
            driveUntilAssigned(task2, harness2, 2);

            Assertions.assertEquals(
                    Collections.singletonList("idx-a"), harness2.assignedIndices(0));
            Assertions.assertEquals(
                    Collections.singletonList("idx-b"), harness2.assignedIndices(1));
        }
    }

    private static ReadonlyConfig createSourceConfig() {
        Map<String, Object> fields = Collections.singletonMap("c_int", "int");
        Map<String, Object> schema = Collections.singletonMap("fields", fields);
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("hosts", Collections.singletonList("http://localhost:9200"));
        cfg.put("index", "idx-*");
        cfg.put("schema", schema);
        return ReadonlyConfig.fromMap(cfg);
    }

    private static void driveUntilAssigned(
            SourceSplitEnumeratorTask<ElasticsearchSourceSplit> task,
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

    private static final class TaskHarness {
        private final ElasticsearchSource source;
        private final Serializer<ElasticsearchSourceSplit> splitSerializer;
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
                ElasticsearchSource source, Serializer<ElasticsearchSourceSplit> splitSerializer) {
            this.source = source;
            this.splitSerializer = splitSerializer;
        }

        private void failOnReaderDelivery(int subtaskIndex) {
            this.failingReader = subtaskIndex;
        }

        private SourceSplitEnumeratorTask<ElasticsearchSourceSplit> newStartedTask(long jobId)
                throws Exception {
            SourceAction<?, ElasticsearchSourceSplit, ElasticsearchSourceState> action =
                    new SourceAction<>(
                            1L, "Elasticsearch", source, new HashSet<>(), Collections.emptySet());
            action.setParallelism(2);

            SourceSplitEnumeratorTask<ElasticsearchSourceSplit> task =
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

        private List<ElasticsearchSourceSplit> deserializeAssignedSplits(int subtaskIndex)
                throws Exception {
            List<ElasticsearchSourceSplit> result = new ArrayList<>();
            for (List<byte[]> batch :
                    assignedSplitBytes.getOrDefault(subtaskIndex, Collections.emptyList())) {
                for (byte[] bytes : batch) {
                    result.add(splitSerializer.deserialize(bytes));
                }
            }
            return result;
        }

        private List<String> assignedIndices(int subtaskIndex) throws Exception {
            List<String> indices = new ArrayList<>();
            for (ElasticsearchSourceSplit split : deserializeAssignedSplits(subtaskIndex)) {
                indices.add(split.getElasticsearchConfig().getIndex());
            }
            return indices;
        }

        private int totalAssignedCount() throws Exception {
            return deserializeAssignedSplits(0).size() + deserializeAssignedSplits(1).size();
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
