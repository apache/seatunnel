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

package org.apache.seatunnel.engine.server.task;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;

public class SinkAggregatedCommitterTaskTest {

    private SinkAggregatedCommitterTask<String, String> task;
    private SinkAction<SeaTunnelRow, ?, String, String> mockSinkAction;
    private SinkAggregatedCommitter<String, String> mockAggregatedCommitter;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        mockSinkAction = Mockito.mock(SinkAction.class);
        mockAggregatedCommitter = Mockito.mock(SinkAggregatedCommitter.class);

        Mockito.when(mockSinkAction.getParallelism()).thenReturn(1);
        Mockito.when(mockAggregatedCommitter.commit(Mockito.anyList()))
                .thenReturn(Collections.emptyList());
        Mockito.when(mockAggregatedCommitter.combine(Mockito.anyList())).thenReturn("combined");

        TaskLocation taskLocation = new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 1L, 1);

        task =
                new SinkAggregatedCommitterTask<>(
                        1L, taskLocation, mockSinkAction, mockAggregatedCommitter);

        // Initialize internal maps via reflection since init() requires more setup
        Field commitInfoCacheField =
                SinkAggregatedCommitterTask.class.getDeclaredField("commitInfoCache");
        commitInfoCacheField.setAccessible(true);
        commitInfoCacheField.set(task, new java.util.concurrent.ConcurrentHashMap<>());

        Field checkpointBarrierCounterField =
                SinkAggregatedCommitterTask.class.getDeclaredField("checkpointBarrierCounter");
        checkpointBarrierCounterField.setAccessible(true);
        checkpointBarrierCounterField.set(task, new java.util.concurrent.ConcurrentHashMap<>());

        Field checkpointCommitInfoMapField =
                SinkAggregatedCommitterTask.class.getDeclaredField("checkpointCommitInfoMap");
        checkpointCommitInfoMapField.setAccessible(true);
        checkpointCommitInfoMapField.set(task, new java.util.concurrent.ConcurrentHashMap<>());
    }

    @Test
    void testCheckpointCacheCleanupAfterNotifyCheckpointComplete() throws Exception {
        // Simulate receiving commit info for multiple checkpoints
        task.receivedWriterCommitInfo(1L, "commitInfo1");
        task.receivedWriterCommitInfo(2L, "commitInfo2");
        task.receivedWriterCommitInfo(3L, "commitInfo3");

        // Simulate barrier counter entries
        Map<Long, Integer> checkpointBarrierCounter = getCheckpointBarrierCounter();
        checkpointBarrierCounter.put(1L, 1);
        checkpointBarrierCounter.put(2L, 1);
        checkpointBarrierCounter.put(3L, 1);

        // Simulate checkpointCommitInfoMap entries
        ConcurrentMap<Long, List<String>> checkpointCommitInfoMap = getCheckpointCommitInfoMap();
        checkpointCommitInfoMap.put(1L, Collections.singletonList("aggregated1"));
        checkpointCommitInfoMap.put(2L, Collections.singletonList("aggregated2"));
        checkpointCommitInfoMap.put(3L, Collections.singletonList("aggregated3"));

        // Verify initial state - all caches have data
        ConcurrentMap<Long, List<String>> commitInfoCache = getCommitInfoCache();
        Assertions.assertEquals(3, commitInfoCache.size());
        Assertions.assertEquals(3, checkpointBarrierCounter.size());
        Assertions.assertEquals(3, checkpointCommitInfoMap.size());

        // Notify checkpoint 2 complete - should clean up checkpoints 1 and 2
        task.notifyCheckpointComplete(2L);

        // Verify that checkpoints 1 and 2 are cleaned from all caches
        Assertions.assertFalse(
                commitInfoCache.containsKey(1L),
                "commitInfoCache should not contain checkpoint 1 after completion");
        Assertions.assertFalse(
                commitInfoCache.containsKey(2L),
                "commitInfoCache should not contain checkpoint 2 after completion");
        Assertions.assertTrue(
                commitInfoCache.containsKey(3L),
                "commitInfoCache should still contain checkpoint 3");

        Assertions.assertFalse(
                checkpointBarrierCounter.containsKey(1L),
                "checkpointBarrierCounter should not contain checkpoint 1 after completion");
        Assertions.assertFalse(
                checkpointBarrierCounter.containsKey(2L),
                "checkpointBarrierCounter should not contain checkpoint 2 after completion");
        Assertions.assertTrue(
                checkpointBarrierCounter.containsKey(3L),
                "checkpointBarrierCounter should still contain checkpoint 3");

        Assertions.assertFalse(
                checkpointCommitInfoMap.containsKey(1L),
                "checkpointCommitInfoMap should not contain checkpoint 1 after completion");
        Assertions.assertFalse(
                checkpointCommitInfoMap.containsKey(2L),
                "checkpointCommitInfoMap should not contain checkpoint 2 after completion");
        Assertions.assertTrue(
                checkpointCommitInfoMap.containsKey(3L),
                "checkpointCommitInfoMap should still contain checkpoint 3");
    }

    @Test
    void testCheckpointBarrierCountersAreCleanedWithoutCommitInfo() throws Exception {
        Map<Long, Integer> checkpointBarrierCounter = getCheckpointBarrierCounter();
        checkpointBarrierCounter.put(1L, 1);
        checkpointBarrierCounter.put(2L, 1);
        checkpointBarrierCounter.put(3L, 1);

        task.notifyCheckpointComplete(2L);

        Assertions.assertFalse(
                checkpointBarrierCounter.containsKey(1L),
                "completed empty checkpoints must not retain barrier counters");
        Assertions.assertFalse(
                checkpointBarrierCounter.containsKey(2L),
                "completed empty checkpoints must not retain barrier counters");
        Assertions.assertTrue(
                checkpointBarrierCounter.containsKey(3L),
                "future checkpoints must retain their barrier counters");
    }

    @Test
    void testCheckpointCacheCleanupAfterNotifyCheckpointAborted() throws Exception {
        // Simulate receiving commit info for a checkpoint
        task.receivedWriterCommitInfo(5L, "commitInfo5");

        // Simulate barrier counter entry
        Map<Long, Integer> checkpointBarrierCounter = getCheckpointBarrierCounter();
        checkpointBarrierCounter.put(5L, 1);

        // Simulate checkpointCommitInfoMap entry
        ConcurrentMap<Long, List<String>> checkpointCommitInfoMap = getCheckpointCommitInfoMap();
        checkpointCommitInfoMap.put(5L, Collections.singletonList("aggregated5"));

        // Verify initial state
        ConcurrentMap<Long, List<String>> commitInfoCache = getCommitInfoCache();
        Assertions.assertTrue(commitInfoCache.containsKey(5L));
        Assertions.assertTrue(checkpointBarrierCounter.containsKey(5L));
        Assertions.assertTrue(checkpointCommitInfoMap.containsKey(5L));

        // Notify checkpoint 5 aborted
        task.notifyCheckpointAborted(5L);

        // Verify that checkpoint 5 is cleaned from all caches
        Assertions.assertFalse(
                commitInfoCache.containsKey(5L),
                "commitInfoCache should not contain checkpoint 5 after abort");
        Assertions.assertFalse(
                checkpointBarrierCounter.containsKey(5L),
                "checkpointBarrierCounter should not contain checkpoint 5 after abort");
        Assertions.assertFalse(
                checkpointCommitInfoMap.containsKey(5L),
                "checkpointCommitInfoMap should not contain checkpoint 5 after abort");
    }

    @Test
    void testCleanupDoesNotAffectFutureCheckpoints() throws Exception {
        // Verify that cleaning up checkpoint N does not affect checkpoint N+1 data
        // This is critical for ensuring the fix doesn't break normal operation

        // Setup checkpoints 1, 2, 3
        task.receivedWriterCommitInfo(1L, "commitInfo1");
        task.receivedWriterCommitInfo(2L, "commitInfo2");
        task.receivedWriterCommitInfo(3L, "commitInfo3");

        Map<Long, Integer> checkpointBarrierCounter = getCheckpointBarrierCounter();
        checkpointBarrierCounter.put(1L, 1);
        checkpointBarrierCounter.put(2L, 1);
        checkpointBarrierCounter.put(3L, 1);

        ConcurrentMap<Long, List<String>> checkpointCommitInfoMap = getCheckpointCommitInfoMap();
        checkpointCommitInfoMap.put(1L, Collections.singletonList("aggregated1"));
        checkpointCommitInfoMap.put(2L, Collections.singletonList("aggregated2"));
        checkpointCommitInfoMap.put(3L, Collections.singletonList("aggregated3"));

        // Complete checkpoint 1
        task.notifyCheckpointComplete(1L);

        // Verify checkpoint 1 is cleaned
        ConcurrentMap<Long, List<String>> commitInfoCache = getCommitInfoCache();
        Assertions.assertFalse(commitInfoCache.containsKey(1L));
        Assertions.assertFalse(checkpointBarrierCounter.containsKey(1L));
        Assertions.assertFalse(checkpointCommitInfoMap.containsKey(1L));

        // Verify checkpoints 2 and 3 are intact with correct data
        Assertions.assertTrue(commitInfoCache.containsKey(2L));
        Assertions.assertTrue(commitInfoCache.containsKey(3L));
        Assertions.assertEquals(1, commitInfoCache.get(2L).size());
        Assertions.assertEquals("commitInfo2", commitInfoCache.get(2L).get(0));
        Assertions.assertEquals(1, commitInfoCache.get(3L).size());
        Assertions.assertEquals("commitInfo3", commitInfoCache.get(3L).get(0));

        Assertions.assertTrue(checkpointBarrierCounter.containsKey(2L));
        Assertions.assertTrue(checkpointBarrierCounter.containsKey(3L));
        Assertions.assertEquals(1, checkpointBarrierCounter.get(2L));
        Assertions.assertEquals(1, checkpointBarrierCounter.get(3L));

        Assertions.assertTrue(checkpointCommitInfoMap.containsKey(2L));
        Assertions.assertTrue(checkpointCommitInfoMap.containsKey(3L));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testTriggerBarrierCarriesUncompletedCheckpointsAndCommitsInOrder() throws Exception {
        DefaultSerializer<String> serializer = new DefaultSerializer<>();
        Field serializerField =
                SinkAggregatedCommitterTask.class.getDeclaredField(
                        "aggregatedCommitInfoSerializer");
        serializerField.setAccessible(true);
        serializerField.set(task, serializer);

        Field writerAddressMapField =
                SinkAggregatedCommitterTask.class.getDeclaredField("writerAddressMap");
        writerAddressMapField.setAccessible(true);
        writerAddressMapField.set(task, new java.util.concurrent.ConcurrentHashMap<>());

        TaskExecutionContext executionContext = Mockito.mock(TaskExecutionContext.class);
        InvocationFuture<Object> completedFuture = Mockito.mock(InvocationFuture.class);
        Mockito.when(executionContext.sendToMaster(Mockito.any())).thenReturn(completedFuture);
        task.setTaskExecutionContext(executionContext);

        Mockito.when(mockAggregatedCommitter.combine(Collections.singletonList("commitInfo1")))
                .thenReturn("aggregated1");
        Mockito.when(mockAggregatedCommitter.combine(Collections.singletonList("commitInfo2")))
                .thenReturn("aggregated2");

        // Checkpoint 1 is prepared (e.g. timed out and tolerated on coordinator), then checkpoint 2
        // arrives before checkpoint 1 is notified complete.
        task.receivedWriterCommitInfo(1L, "commitInfo1");
        task.triggerBarrier(new CheckpointBarrier(1L, 100L, CheckpointType.CHECKPOINT_TYPE));

        task.receivedWriterCommitInfo(2L, "commitInfo2");
        task.triggerBarrier(new CheckpointBarrier(2L, 200L, CheckpointType.CHECKPOINT_TYPE));

        ArgumentCaptor<TaskAcknowledgeOperation> ackCaptor =
                ArgumentCaptor.forClass(TaskAcknowledgeOperation.class);
        Mockito.verify(executionContext, Mockito.times(2)).sendToMaster(ackCaptor.capture());

        // Checkpoint 2 state must persist BOTH checkpoint 1 and checkpoint 2 in ascending order so
        // restore commits both if a crash happens before notifyCheckpointComplete(2).
        TaskAcknowledgeOperation cp2Ack = ackCaptor.getAllValues().get(1);
        Assertions.assertEquals(2L, cp2Ack.getBarrier().getId());
        List<ActionSubtaskState> states = cp2Ack.getStates();
        Assertions.assertEquals(1, states.size());
        List<byte[]> serializedInfos = states.get(0).getState();
        Assertions.assertEquals(2, serializedInfos.size());
        Assertions.assertEquals("aggregated1", serializer.deserialize(serializedInfos.get(0)));
        Assertions.assertEquals("aggregated2", serializer.deserialize(serializedInfos.get(1)));

        // Completing checkpoint 2 commits [aggregated1, aggregated2] in ascending checkpoint order.
        task.notifyCheckpointComplete(2L);
        ArgumentCaptor<List<String>> commitCaptor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(mockAggregatedCommitter).commit(commitCaptor.capture());
        Assertions.assertEquals(
                Arrays.asList("aggregated1", "aggregated2"), commitCaptor.getValue());
        Assertions.assertTrue(getCheckpointCommitInfoMap().isEmpty());
        Assertions.assertTrue(getCommitInfoCache().isEmpty());
        Assertions.assertTrue(getCheckpointBarrierCounter().isEmpty());
    }

    @Test
    @SuppressWarnings("unchecked")
    void testDroppedBarrierOnOneWriterPreservesPartialCommitInfoAcrossLaterCheckpointAndRestore()
            throws Exception {
        Mockito.when(mockSinkAction.getParallelism()).thenReturn(2);
        TaskLocation taskLocation = new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 1L, 1);
        task =
                new SinkAggregatedCommitterTask<>(
                        1L, taskLocation, mockSinkAction, mockAggregatedCommitter);
        initInternalMapsForTest(task);

        DefaultSerializer<String> serializer = new DefaultSerializer<>();
        TaskExecutionContext executionContext = attachSerializerAndContext(task, serializer);

        Mockito.when(mockAggregatedCommitter.combine(Collections.singletonList("writer0-cp1")))
                .thenReturn("aggregated-partial-cp1");
        Mockito.when(mockAggregatedCommitter.combine(Arrays.asList("writer0-cp2", "writer1-cp2")))
                .thenReturn("aggregated-cp2");
        Mockito.when(mockAggregatedCommitter.restoreCommit(Mockito.anyList()))
                .thenReturn(Collections.emptyList());

        // Writer 0 prepares checkpoint 1 and delivers its barrier, while writer 1 never reaches
        // checkpoint 1 (dropped barrier). Checkpoint 1 remains uncombined in commitInfoCache.
        task.receivedWriterCommitInfo(1L, "writer0-cp1");
        task.triggerBarrier(new CheckpointBarrier(1L, 100L, CheckpointType.CHECKPOINT_TYPE));

        Mockito.verify(executionContext, Mockito.never()).sendToMaster(Mockito.any());
        Assertions.assertTrue(getCommitInfoCache().containsKey(1L));
        Assertions.assertFalse(getCheckpointCommitInfoMap().containsKey(1L));

        // Checkpoint 1 is tolerated; both writers now reach checkpoint 2.
        task.receivedWriterCommitInfo(2L, "writer0-cp2");
        task.triggerBarrier(new CheckpointBarrier(2L, 200L, CheckpointType.CHECKPOINT_TYPE));
        Mockito.verify(executionContext, Mockito.never()).sendToMaster(Mockito.any());

        task.receivedWriterCommitInfo(2L, "writer1-cp2");
        task.triggerBarrier(new CheckpointBarrier(2L, 200L, CheckpointType.CHECKPOINT_TYPE));

        ArgumentCaptor<TaskAcknowledgeOperation> ackCaptor =
                ArgumentCaptor.forClass(TaskAcknowledgeOperation.class);
        Mockito.verify(executionContext, Mockito.times(1)).sendToMaster(ackCaptor.capture());

        // Checkpoint 2 must promote and persist BOTH the partial checkpoint 1 contribution and
        // checkpoint 2 in ascending order, leaving no uncombined entry behind.
        TaskAcknowledgeOperation cp2Ack = ackCaptor.getValue();
        Assertions.assertEquals(2L, cp2Ack.getBarrier().getId());
        List<ActionSubtaskState> states = cp2Ack.getStates();
        Assertions.assertEquals(1, states.size());
        List<byte[]> serializedInfos = states.get(0).getState();
        Assertions.assertEquals(2, serializedInfos.size());
        Assertions.assertEquals(
                "aggregated-partial-cp1", serializer.deserialize(serializedInfos.get(0)));
        Assertions.assertEquals("aggregated-cp2", serializer.deserialize(serializedInfos.get(1)));
        Assertions.assertTrue(getCommitInfoCache().isEmpty());

        // Verify recovery from checkpoint 2 restores both batches in ascending order.
        SinkAggregatedCommitterTask<String, String> restoredTask =
                new SinkAggregatedCommitterTask<>(
                        1L, taskLocation, mockSinkAction, mockAggregatedCommitter);
        initInternalMapsForTest(restoredTask);
        attachSerializerAndContext(restoredTask, serializer);
        restoredTask.restoreState(states);
        ArgumentCaptor<List<String>> restoreCaptor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(mockAggregatedCommitter).restoreCommit(restoreCaptor.capture());
        Assertions.assertEquals(
                Arrays.asList("aggregated-partial-cp1", "aggregated-cp2"),
                restoreCaptor.getValue());

        // Verify normal completion of checkpoint 2 commits both batches in ascending order.
        task.notifyCheckpointComplete(2L);
        ArgumentCaptor<List<String>> commitCaptor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(mockAggregatedCommitter).commit(commitCaptor.capture());
        Assertions.assertEquals(
                Arrays.asList("aggregated-partial-cp1", "aggregated-cp2"), commitCaptor.getValue());
        Assertions.assertTrue(getCheckpointCommitInfoMap().isEmpty());
        Assertions.assertTrue(getCommitInfoCache().isEmpty());
        Assertions.assertTrue(getCheckpointBarrierCounter().isEmpty());
    }

    @Test
    @SuppressWarnings("unchecked")
    void testDroppedBarrierPartialCommitInfoCarriedForwardWhenNextCheckpointHasNoWrites()
            throws Exception {
        Mockito.when(mockSinkAction.getParallelism()).thenReturn(2);
        TaskLocation taskLocation = new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 1L, 1);
        task =
                new SinkAggregatedCommitterTask<>(
                        1L, taskLocation, mockSinkAction, mockAggregatedCommitter);
        initInternalMapsForTest(task);

        DefaultSerializer<String> serializer = new DefaultSerializer<>();
        TaskExecutionContext executionContext = attachSerializerAndContext(task, serializer);

        Mockito.when(mockAggregatedCommitter.combine(Collections.singletonList("writer0-cp1")))
                .thenReturn("aggregated-partial-cp1");

        // Writer 0 prepares checkpoint 1 while writer 1 drops checkpoint 1.
        task.receivedWriterCommitInfo(1L, "writer0-cp1");
        task.triggerBarrier(new CheckpointBarrier(1L, 100L, CheckpointType.CHECKPOINT_TYPE));

        // Both writers reach checkpoint 2 with no new prepared commit infos.
        task.triggerBarrier(new CheckpointBarrier(2L, 200L, CheckpointType.CHECKPOINT_TYPE));
        task.triggerBarrier(new CheckpointBarrier(2L, 200L, CheckpointType.CHECKPOINT_TYPE));

        ArgumentCaptor<TaskAcknowledgeOperation> ackCaptor =
                ArgumentCaptor.forClass(TaskAcknowledgeOperation.class);
        Mockito.verify(executionContext, Mockito.times(1)).sendToMaster(ackCaptor.capture());

        List<byte[]> serializedInfos = ackCaptor.getValue().getStates().get(0).getState();
        Assertions.assertEquals(1, serializedInfos.size());
        Assertions.assertEquals(
                "aggregated-partial-cp1", serializer.deserialize(serializedInfos.get(0)));

        task.notifyCheckpointComplete(2L);
        ArgumentCaptor<List<String>> commitCaptor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(mockAggregatedCommitter).commit(commitCaptor.capture());
        Assertions.assertEquals(
                Collections.singletonList("aggregated-partial-cp1"), commitCaptor.getValue());
        Assertions.assertTrue(getCheckpointCommitInfoMap().isEmpty());
        Assertions.assertTrue(getCommitInfoCache().isEmpty());
        Assertions.assertTrue(getCheckpointBarrierCounter().isEmpty());
    }

    private void initInternalMapsForTest(SinkAggregatedCommitterTask<String, String> target)
            throws Exception {
        Field commitInfoCacheField =
                SinkAggregatedCommitterTask.class.getDeclaredField("commitInfoCache");
        commitInfoCacheField.setAccessible(true);
        commitInfoCacheField.set(target, new java.util.concurrent.ConcurrentHashMap<>());

        Field checkpointBarrierCounterField =
                SinkAggregatedCommitterTask.class.getDeclaredField("checkpointBarrierCounter");
        checkpointBarrierCounterField.setAccessible(true);
        checkpointBarrierCounterField.set(target, new java.util.concurrent.ConcurrentHashMap<>());

        Field checkpointCommitInfoMapField =
                SinkAggregatedCommitterTask.class.getDeclaredField("checkpointCommitInfoMap");
        checkpointCommitInfoMapField.setAccessible(true);
        checkpointCommitInfoMapField.set(target, new java.util.concurrent.ConcurrentHashMap<>());

        Field restoreCompleteField = AbstractTask.class.getDeclaredField("restoreComplete");
        restoreCompleteField.setAccessible(true);
        restoreCompleteField.set(target, new CompletableFuture<>());
    }

    @SuppressWarnings("unchecked")
    private TaskExecutionContext attachSerializerAndContext(
            SinkAggregatedCommitterTask<String, String> target,
            DefaultSerializer<String> serializer)
            throws Exception {
        Field serializerField =
                SinkAggregatedCommitterTask.class.getDeclaredField(
                        "aggregatedCommitInfoSerializer");
        serializerField.setAccessible(true);
        serializerField.set(target, serializer);

        Field writerAddressMapField =
                SinkAggregatedCommitterTask.class.getDeclaredField("writerAddressMap");
        writerAddressMapField.setAccessible(true);
        writerAddressMapField.set(target, new java.util.concurrent.ConcurrentHashMap<>());

        TaskExecutionContext executionContext = Mockito.mock(TaskExecutionContext.class);
        InvocationFuture<Object> completedFuture = Mockito.mock(InvocationFuture.class);
        Mockito.when(executionContext.sendToMaster(Mockito.any())).thenReturn(completedFuture);
        target.setTaskExecutionContext(executionContext);
        return executionContext;
    }

    @SuppressWarnings("unchecked")
    private ConcurrentMap<Long, List<String>> getCommitInfoCache() throws Exception {
        Field field = SinkAggregatedCommitterTask.class.getDeclaredField("commitInfoCache");
        field.setAccessible(true);
        return (ConcurrentMap<Long, List<String>>) field.get(task);
    }

    @SuppressWarnings("unchecked")
    private Map<Long, Integer> getCheckpointBarrierCounter() throws Exception {
        Field field =
                SinkAggregatedCommitterTask.class.getDeclaredField("checkpointBarrierCounter");
        field.setAccessible(true);
        return (Map<Long, Integer>) field.get(task);
    }

    @SuppressWarnings("unchecked")
    private ConcurrentMap<Long, List<String>> getCheckpointCommitInfoMap() throws Exception {
        Field field = SinkAggregatedCommitterTask.class.getDeclaredField("checkpointCommitInfoMap");
        field.setAccessible(true);
        return (ConcurrentMap<Long, List<String>>) field.get(task);
    }
}
