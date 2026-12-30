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

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableAggregatedCommitInfo;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableCommitInfo;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSinkAggregatedCommitter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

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
        initializeCaches(task);
    }

    private static void initializeCaches(SinkAggregatedCommitterTask<?, ?> task) throws Exception {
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
    void permissionLostAtCommitRetainsTheWholeTransaction() throws Exception {
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        task.setTaskExecutionContext(context);
        var checks = new AtomicInteger();
        Mockito.when(context.getExecutionLease())
                .thenReturn(
                        () -> {
                            if (checks.incrementAndGet() == 2) {
                                throw new IllegalStateException("revoked just before commit");
                            }
                        });
        task.receivedWriterCommitInfo(12L, "writer");
        getCheckpointBarrierCounter().put(12L, 1);
        getCheckpointCommitInfoMap().put(12L, Collections.singletonList("transaction"));
        Assertions.assertThrows(
                IllegalStateException.class, () -> task.notifyCheckpointComplete(12L));
        Mockito.verify(mockAggregatedCommitter, Mockito.never()).commit(Mockito.anyList());
        Assertions.assertTrue(getCheckpointCommitInfoMap().containsKey(12L));
        Assertions.assertTrue(getCommitInfoCache().containsKey(12L));
        Assertions.assertTrue(getCheckpointBarrierCounter().containsKey(12L));
        task.notifyCheckpointComplete(12L);
        Mockito.verify(mockAggregatedCommitter).commit(Collections.singletonList("transaction"));
    }

    @Test
    void unknownCommitCannotBeAcknowledgedByAnEmptyReplay() throws Exception {
        getCheckpointCommitInfoMap().put(12L, Collections.singletonList("transaction"));
        Mockito.when(mockAggregatedCommitter.commit(Collections.singletonList("transaction")))
                .thenThrow(new IOException("lost commit reply"));
        Assertions.assertThrows(IOException.class, () -> task.notifyCheckpointComplete(12L));
        Assertions.assertThrows(
                IllegalStateException.class, () -> task.notifyCheckpointComplete(12L));
        Assertions.assertThrows(
                IllegalStateException.class, () -> task.notifyCheckpointAborted(12L));
        Mockito.verify(mockAggregatedCommitter, Mockito.never()).abort(Mockito.any());
        Mockito.verify(mockAggregatedCommitter).commit(Mockito.anyList());
    }

    @Test
    void revokedBeforeFirstTableAllowsSafeRetryButPartialCommitCannotReplay() throws Exception {
        assertPartialDecisionCannotReplay(true);
    }

    @Test
    void revokedBeforeFirstTableAllowsSafeRetryButPartialAbortCannotReplay() throws Exception {
        assertPartialDecisionCannotReplay(false);
    }

    @SuppressWarnings("unchecked")
    private void assertPartialDecisionCannotReplay(boolean commit) throws Exception {
        SinkAggregatedCommitter<String, String> first = Mockito.mock(SinkAggregatedCommitter.class);
        SinkAggregatedCommitter<String, String> second =
                Mockito.mock(SinkAggregatedCommitter.class);
        Map<String, SinkAggregatedCommitter<?, ?>> tables = new LinkedHashMap<>();
        tables.put("a", first);
        tables.put("b", second);
        SinkAction<SeaTunnelRow, ?, MultiTableCommitInfo, MultiTableAggregatedCommitInfo> action =
                Mockito.mock(SinkAction.class);
        var location = new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 1L, 1);
        var multi =
                new SinkAggregatedCommitterTask<>(
                        1L, location, action, new MultiTableSinkAggregatedCommitter(tables));
        initializeCaches(multi);
        pendingCommits(multi)
                .put(
                        13L,
                        List.of(
                                new MultiTableAggregatedCommitInfo(
                                        Map.of("a", "first", "b", "second"))));
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        multi.setTaskExecutionContext(context);
        AtomicInteger remaining = new AtomicInteger(1);
        Mockito.when(context.getExecutionLease())
                .thenReturn(
                        () -> {
                            if (remaining.getAndDecrement() <= 0) {
                                throw new IllegalStateException("revoked at table");
                            }
                        });
        Executable notification =
                commit
                        ? () -> multi.notifyCheckpointComplete(13L)
                        : () -> multi.notifyCheckpointAborted(13L);
        // First grant covers only notification admission. No connector has started.
        Assertions.assertThrows(IllegalStateException.class, notification);
        Mockito.verifyNoInteractions(first, second);
        // A fresh grant covers admission and table A. Losing B now forbids a replay.
        remaining.set(2);
        Assertions.assertThrows(IllegalStateException.class, notification);
        if (commit) {
            Mockito.verify(first).commit(List.of("first"));
        } else {
            Mockito.verify(first).abort(List.of("first"));
        }
        Assertions.assertTrue(pendingCommits(multi).containsKey(13L));
        remaining.set(10);
        Assertions.assertThrows(
                IllegalStateException.class, () -> multi.notifyCheckpointComplete(13L));
        Assertions.assertThrows(
                IllegalStateException.class, () -> multi.notifyCheckpointAborted(13L));
        Mockito.verifyNoMoreInteractions(first, second);
    }

    @Test
    void deniedCheckpointCannotDiscardPendingCommit() throws Exception {
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        task.setTaskExecutionContext(context);
        Mockito.when(context.getExecutionLease())
                .thenReturn(
                        () -> {
                            throw new IllegalStateException("expired");
                        });
        List<String> pending = Collections.singletonList("transaction");
        getCheckpointCommitInfoMap().put(11L, pending);
        Assertions.assertThrows(
                IllegalStateException.class, () -> task.notifyCheckpointComplete(11L));
        Mockito.verify(mockAggregatedCommitter, Mockito.never()).commit(Mockito.anyList());
        Assertions.assertEquals(pending, getCheckpointCommitInfoMap().get(11L));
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

    private ConcurrentMap<Long, List<String>> getCheckpointCommitInfoMap() throws Exception {
        return pendingCommits(task);
    }

    @SuppressWarnings("unchecked")
    private static <T> ConcurrentMap<Long, List<T>> pendingCommits(
            SinkAggregatedCommitterTask<?, T> task) throws Exception {
        Field field = SinkAggregatedCommitterTask.class.getDeclaredField("checkpointCommitInfoMap");
        field.setAccessible(true);
        return (ConcurrentMap<Long, List<T>>) field.get(task);
    }
}
