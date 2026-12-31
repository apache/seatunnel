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

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.flow.SinkFlowLifeCycle;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkPrepareCommitOperation;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalMatchers;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentMap;

public class SinkAggregatedCommitterTaskTest {

    private static final ActionStateKey SINK_STATE_KEY =
            new ActionStateKey("ActionStateKey - sink");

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

    /**
     * A checkpoint written while the sink had no aggregated committer stores the writer state under
     * the sink's key but no coordinator state, so the restore passes a null state for this task.
     * The restore must go on with nothing to commit again.
     */
    @Test
    void testRestoreWithoutAggregatedCommitterStateCommitsNothing() throws Exception {
        Mockito.when(mockAggregatedCommitter.restoreCommit(Mockito.anyList()))
                .thenReturn(Collections.emptyList());
        // Created by init(), which this test does not run.
        Field restoreCompleteField = AbstractTask.class.getDeclaredField("restoreComplete");
        restoreCompleteField.setAccessible(true);
        restoreCompleteField.set(task, new CompletableFuture<Void>());

        task.restoreState(Collections.singletonList(null));

        Mockito.verify(mockAggregatedCommitter).restoreCommit(Collections.emptyList());
        Assertions.assertTrue(((CompletableFuture<?>) restoreCompleteField.get(task)).isDone());
    }

    /**
     * The committer cannot commit the restored checkpoint's commit info again, for example because
     * the transaction's outcome is unknown. The restore must fail and stay incomplete, so the job
     * does not move past that checkpoint.
     */
    @Test
    void testRestoreFailsWhenTheRestoredCommitInfoCannotBeCommitted() throws Exception {
        Mockito.when(mockAggregatedCommitter.restoreCommit(Mockito.anyList()))
                .thenThrow(new IOException("outcome unknown"));
        Field restoreCompleteField = AbstractTask.class.getDeclaredField("restoreComplete");
        restoreCompleteField.setAccessible(true);
        restoreCompleteField.set(task, new CompletableFuture<Void>());

        IOException e =
                Assertions.assertThrows(
                        IOException.class,
                        () -> task.restoreState(Collections.singletonList(null)));

        Assertions.assertEquals("outcome unknown", e.getMessage());
        Assertions.assertFalse(((CompletableFuture<?>) restoreCompleteField.get(task)).isDone());
    }

    /**
     * A sink used without the multi-table wrapper passes its own commit info serializer to the
     * engine, and that serializer may reject null. A writer with nothing to commit, such as an idle
     * or non-2PC Doris writer, must still send the barrier on, with a null payload.
     */
    @Test
    void testWriterWithoutCommitInfoSendsTheBarrierWithNullPayload() throws Exception {
        Barrier barrier = snapshotBarrier();
        SeaTunnelTask writerTask = Mockito.mock(SeaTunnelTask.class);
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        Mockito.when(writer.prepareCommit(Mockito.anyLong())).thenReturn(Optional.empty());

        Assertions.assertNull(sentCommitInfo(writerTask, writer, barrier));
        Mockito.verify(writerTask).ack(barrier);
        Mockito.verify(writer, Mockito.never()).abortPrepare();
    }

    @Test
    void testWriterWithCommitInfoSendsTheSerializedPayload() throws Exception {
        Barrier barrier = snapshotBarrier();
        SeaTunnelTask writerTask = Mockito.mock(SeaTunnelTask.class);
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        Mockito.when(writer.prepareCommit(Mockito.anyLong())).thenReturn(Optional.of("txn-1"));

        Assertions.assertArrayEquals(
                "txn-1".getBytes(StandardCharsets.UTF_8),
                sentCommitInfo(writerTask, writer, barrier));
        Mockito.verify(writerTask).ack(barrier);
        // The aggregated committer task keeps the commit info in its own checkpoint state.
        Mockito.verify(writerTask)
                .addState(Mockito.eq(barrier), Mockito.any(), Mockito.anyList(), Mockito.isNull());
    }

    /**
     * A sink that commits in the writer's own task commits after the checkpoint is stored. The
     * checkpoint must keep the commit info, or a restore after a failed commit has nothing to
     * commit again.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testWriterWithItsOwnCommitterKeepsTheCommitInfoInTheCheckpoint() throws Exception {
        Barrier barrier = snapshotBarrier();
        SeaTunnelTask writerTask = Mockito.mock(SeaTunnelTask.class);
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        Mockito.when(writer.prepareCommit(Mockito.anyLong())).thenReturn(Optional.of("txn-1"));
        SinkFlowLifeCycle<SeaTunnelRow, String, String, String> flow =
                writerFlow(writerTask, sink(Mockito.mock(SinkCommitter.class)), false);
        setWriter(flow, writer);

        flow.received(new Record<>(barrier));

        Mockito.verify(writerTask)
                .addState(
                        Mockito.eq(barrier),
                        Mockito.any(),
                        Mockito.anyList(),
                        AdditionalMatchers.aryEq("txn-1".getBytes(StandardCharsets.UTF_8)));
        Mockito.verify(writerTask).ack(barrier);
    }

    /**
     * A checkpoint is stored before the writer's own committer commits it, so a restore cannot tell
     * whether that commit was made. The restored commit info must be committed again before the
     * writer goes on, including that of every former subtask this one takes over after the
     * parallelism was reduced.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testRestoreCommitsTheRestoredCommitInfoAgainBeforeCreatingTheWriter() throws Exception {
        SinkCommitter<String> committer = Mockito.mock(SinkCommitter.class);
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink = sink(committer);
        SinkFlowLifeCycle<SeaTunnelRow, String, String, String> flow =
                writerFlow(Mockito.mock(SeaTunnelTask.class), sink, false);

        flow.restoreState(Arrays.asList(restoredState(0, "txn-1"), restoredState(1, "txn-2")));

        InOrder inOrder = Mockito.inOrder(committer, sink);
        inOrder.verify(committer).commit(Arrays.asList("txn-1", "txn-2"));
        inOrder.verify(sink).createWriter(Mockito.any());
    }

    /**
     * The restored commit info cannot be committed again, for example because the receiving system
     * is still unreachable. The restore must fail before a writer is created, so the job does not
     * move past a checkpoint whose rows are not committed.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testRestoreFailsWhenTheWriterCannotCommitTheRestoredCommitInfoAgain() throws Exception {
        SinkCommitter<String> committer = Mockito.mock(SinkCommitter.class);
        Mockito.when(committer.commit(Mockito.anyList()))
                .thenThrow(new IOException("receiver unreachable"));
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink = sink(committer);
        SinkFlowLifeCycle<SeaTunnelRow, String, String, String> flow =
                writerFlow(Mockito.mock(SeaTunnelTask.class), sink, false);

        IOException e =
                Assertions.assertThrows(
                        IOException.class,
                        () -> flow.restoreState(Collections.singletonList(restoredState(0, "t"))));

        Assertions.assertEquals("receiver unreachable", e.getCause().getMessage());
        Mockito.verify(sink, Mockito.never()).createWriter(Mockito.any());
        Mockito.verify(sink, Mockito.never()).restoreWriter(Mockito.any(), Mockito.anyList());
    }

    /**
     * A checkpoint written before the engine kept the commit info, or by a writer that had nothing
     * to commit, holds none. The restore must go on with nothing to commit again.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testRestoreWithoutCommitInfoInTheCheckpointCommitsNothing() throws Exception {
        SinkCommitter<String> committer = Mockito.mock(SinkCommitter.class);
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink = sink(committer);
        SinkFlowLifeCycle<SeaTunnelRow, String, String, String> flow =
                writerFlow(Mockito.mock(SeaTunnelTask.class), sink, false);

        flow.restoreState(
                Collections.singletonList(
                        new ActionSubtaskState(SINK_STATE_KEY, 0, Collections.emptyList())));

        Mockito.verify(committer, Mockito.never()).commit(Mockito.anyList());
        Mockito.verify(sink).createWriter(Mockito.any());
    }

    /**
     * The restored checkpoint holds commit info, but the sink no longer commits in the writer's own
     * task, for example after it moved to an aggregated committer. That commit info cannot be
     * committed here, and the restore must go on.
     */
    @Test
    void testRestoreGoesOnWhenTheSinkNoLongerHasItsOwnCommitter() throws Exception {
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink = sink(null);
        SinkFlowLifeCycle<SeaTunnelRow, String, String, String> flow =
                writerFlow(Mockito.mock(SeaTunnelTask.class), sink, false);

        flow.restoreState(Collections.singletonList(restoredState(0, "txn-1")));

        Mockito.verify(sink).createWriter(Mockito.any());
    }

    private static ActionSubtaskState restoredState(int index, String commitInfo) {
        return new ActionSubtaskState(
                SINK_STATE_KEY,
                index,
                Collections.emptyList(),
                commitInfo.getBytes(StandardCharsets.UTF_8));
    }

    private static Barrier snapshotBarrier() {
        Barrier barrier = Mockito.mock(Barrier.class);
        Mockito.when(barrier.getId()).thenReturn(1L);
        Mockito.when(barrier.snapshot()).thenReturn(true);
        return barrier;
    }

    /** Runs a checkpoint barrier through the writer's flow and returns the payload it sends. */
    private static byte[] sentCommitInfo(
            SeaTunnelTask writerTask,
            SinkWriter<SeaTunnelRow, String, String> writer,
            Barrier barrier)
            throws Exception {
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        Mockito.when(writerTask.getExecutionContext()).thenReturn(context);
        ArgumentCaptor<Operation> sent = ArgumentCaptor.forClass(Operation.class);
        Mockito.when(context.sendToMember(sent.capture(), Mockito.any()))
                .thenReturn(Mockito.mock(InvocationFuture.class));
        SinkFlowLifeCycle<SeaTunnelRow, String, String, String> flow =
                writerFlow(writerTask, sink(null), true);
        setWriter(flow, writer);

        flow.received(new Record<>(barrier));

        Assertions.assertTrue(sent.getValue() instanceof SinkPrepareCommitOperation);
        Field commitInfos = SinkPrepareCommitOperation.class.getDeclaredField("commitInfos");
        commitInfos.setAccessible(true);
        return (byte[]) commitInfos.get(sent.getValue());
    }

    /**
     * Builds a sink whose writer task commits through {@code committer}, or has no committer of its
     * own when {@code committer} is null.
     */
    @SuppressWarnings("unchecked")
    private static SeaTunnelSink<SeaTunnelRow, String, String, String> sink(
            SinkCommitter<String> committer) throws IOException {
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink =
                Mockito.mock(SeaTunnelSink.class);
        Mockito.when(sink.getWriteCatalogTable()).thenReturn(Optional.empty());
        Mockito.when(sink.getWriterStateSerializer()).thenReturn(Optional.empty());
        Mockito.when(sink.createCommitter()).thenReturn(Optional.ofNullable(committer));
        Mockito.when(sink.getCommitInfoSerializer())
                .thenReturn(Optional.of(new NullRejectingSerializer()));
        Mockito.when(sink.createWriter(Mockito.any())).thenReturn(Mockito.mock(SinkWriter.class));
        return sink;
    }

    /** Builds and initializes the flow of the sink's writer that runs in {@code writerTask}. */
    private static SinkFlowLifeCycle<SeaTunnelRow, String, String, String> writerFlow(
            SeaTunnelTask writerTask,
            SeaTunnelSink<SeaTunnelRow, String, String, String> sink,
            boolean containAggCommitter)
            throws Exception {
        TaskGroupLocation group = new TaskGroupLocation(1L, 1, 1L);
        SinkFlowLifeCycle<SeaTunnelRow, String, String, String> flow =
                new SinkFlowLifeCycle<>(
                        new SinkAction<>(
                                7L, "sink", sink, Collections.emptySet(), Collections.emptySet()),
                        new TaskLocation(group, 2L, 0),
                        0,
                        writerTask,
                        new TaskLocation(group, 1L, 1),
                        containAggCommitter,
                        new CompletableFuture<>(),
                        new SeaTunnelMetricsContext());
        flow.init();
        return flow;
    }

    private static void setWriter(
            SinkFlowLifeCycle<SeaTunnelRow, String, String, String> flow,
            SinkWriter<SeaTunnelRow, String, String> writer)
            throws Exception {
        Field writerField = SinkFlowLifeCycle.class.getDeclaredField("writer");
        writerField.setAccessible(true);
        writerField.set(flow, writer);
    }

    private static class NullRejectingSerializer implements Serializer<String> {
        @Override
        public byte[] serialize(String commitInfo) {
            return commitInfo.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String deserialize(byte[] serialized) {
            return new String(serialized, StandardCharsets.UTF_8);
        }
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
