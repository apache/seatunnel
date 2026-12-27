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

package org.apache.seatunnel.connectors.seatunnel.tdengine.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.tdengine.config.TDengineSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.tdengine.state.TDengineSourceState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class TDengineSourceSplitEnumeratorTest {

    @Test
    public void shouldBalanceSplitsEvenlyAcrossReaders() throws Exception {
        TestingContext context = new TestingContext(4);
        TDengineSourceSplitEnumerator enumerator = newEnumerator(context, null);

        invokeAddPendingSplit(enumerator, buildSplits(10));

        TDengineSourceState state = enumerator.snapshotState(1L);
        Map<Integer, List<TDengineSourceSplit>> pendingSplits = state.getPendingSplits();

        Assertions.assertEquals(4, pendingSplits.size());
        Assertions.assertEquals(3, pendingSplits.get(0).size());
        Assertions.assertEquals(3, pendingSplits.get(1).size());
        Assertions.assertEquals(2, pendingSplits.get(2).size());
        Assertions.assertEquals(2, pendingSplits.get(3).size());
    }

    @Test
    public void shouldContinueRoundRobinAfterRestore() throws Exception {
        TestingContext context = new TestingContext(3);
        TDengineSourceState restoredState = new TDengineSourceState(true, new HashMap<>(), 1);
        TDengineSourceSplitEnumerator enumerator = newEnumerator(context, restoredState);

        invokeAddPendingSplit(
                enumerator, Collections.singletonList(new TDengineSourceSplit("7", "")));

        TDengineSourceState state = enumerator.snapshotState(1L);

        Assertions.assertFalse(state.getPendingSplits().containsKey(0));
        Assertions.assertEquals(1, state.getPendingSplits().get(1).size());
        Assertions.assertFalse(state.getPendingSplits().containsKey(2));
    }

    @Test
    public void shouldReassignReturnedSplitsToOriginalReader() throws Exception {
        TestingContext context = new TestingContext(3);
        TDengineSourceSplitEnumerator enumerator = newEnumerator(context, null);

        enumerator.addSplitsBack(buildSplits(3), 2);

        Assertions.assertEquals(0, context.getAssignedSplitCount(0));
        Assertions.assertEquals(0, context.getAssignedSplitCount(1));
        Assertions.assertEquals(3, context.getAssignedSplitCount(2));

        TDengineSourceState state = enumerator.snapshotState(1L);
        Assertions.assertTrue(state.getPendingSplits().isEmpty());
    }

    @Test
    public void shouldPropagateFailureBeforeSignalingCompletionAndRetryPendingSplits() {
        TestingContext context = new TestingContext(1);
        TDengineSourceSplitEnumerator enumerator = newEnumerator(context, null, "d1001");
        context.failingReader = 0;

        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(IllegalStateException.class, enumerator::run));
        Assertions.assertTrue(context.finishedReaders.isEmpty());
        Assertions.assertEquals(0, context.getAssignedSplitCount(0));
        List<TDengineSourceSplit> pending = enumerator.snapshotState(1L).getPendingSplits().get(0);
        Assertions.assertEquals(1, pending.size());
        Assertions.assertEquals("d1001", pending.get(0).splitId());

        enumerator.run();

        Assertions.assertEquals(pending, context.assignments.get(0));
        Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplits().isEmpty());
        Assertions.assertEquals(Collections.singletonList(0), context.finishedReaders);
    }

    @Test
    public void shouldRestoreOnlyFailedBatchAfterPartialAssignment() {
        TestingContext context = new TestingContext(2);
        TDengineSourceSplitEnumerator enumerator =
                newEnumerator(context, null, "d1001", "d1002", "d1003", "d1004");
        context.failingReader = 1;

        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(IllegalStateException.class, enumerator::run));
        Assertions.assertTrue(context.finishedReaders.isEmpty());
        Assertions.assertEquals(2, context.getAssignedSplitCount(0));
        Assertions.assertEquals(0, context.getAssignedSplitCount(1));
        TDengineSourceState checkpoint = enumerator.snapshotState(1L);
        Assertions.assertEquals(Collections.singleton(1), checkpoint.getPendingSplits().keySet());
        List<TDengineSourceSplit> pending = checkpoint.getPendingSplits().get(1);
        Assertions.assertEquals(2, pending.size());
        Assertions.assertEquals("d1002", pending.get(0).splitId());
        Assertions.assertEquals("d1004", pending.get(1).splitId());

        TDengineSourceSplitEnumerator restored = newEnumerator(context, checkpoint);
        restored.run();

        Assertions.assertEquals(2, context.getAssignedSplitCount(0));
        Assertions.assertEquals(pending, context.assignments.get(1));
        Assertions.assertTrue(restored.snapshotState(2L).getPendingSplits().isEmpty());
        Assertions.assertEquals(Arrays.asList(0, 1), context.finishedReaders);
    }

    @Test
    public void shouldKeepReturnedSplitsWhenReassignmentAndRegistrationFail() {
        TestingContext context = new TestingContext(1);
        TDengineSourceSplitEnumerator enumerator = newEnumerator(context, null);
        List<TDengineSourceSplit> returned = buildSplits(2);
        context.failingReader = 0;
        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        IllegalStateException.class, () -> enumerator.addSplitsBack(returned, 0)));
        context.failingReader = 0;
        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        IllegalStateException.class, () -> enumerator.registerReader(0)));
        Assertions.assertEquals(returned, enumerator.snapshotState(1L).getPendingSplits().get(0));
        Assertions.assertTrue(context.finishedReaders.isEmpty());

        enumerator.registerReader(0);
        Assertions.assertEquals(returned, context.assignments.get(0));
        Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplits().isEmpty());
    }

    private TDengineSourceSplitEnumerator newEnumerator(
            TestingContext context, TDengineSourceState sourceState, String... subTables) {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"tbname", "ts"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE, LocalTimeType.LOCAL_DATE_TIME_TYPE
                        });
        TDengineSourceConfig config = new TDengineSourceConfig();
        config.setDatabase("power");
        return new TDengineSourceSplitEnumerator(
                new StableMetadata(rowType, "ts", Arrays.asList(subTables)),
                config,
                sourceState,
                context);
    }

    private void invokeAddPendingSplit(
            TDengineSourceSplitEnumerator enumerator, List<TDengineSourceSplit> splits)
            throws Exception {
        Method addPendingSplit =
                TDengineSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", List.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, splits);
    }

    private List<TDengineSourceSplit> buildSplits(int size) {
        List<TDengineSourceSplit> splits = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            splits.add(new TDengineSourceSplit(String.valueOf(i), "query-" + i));
        }
        return splits;
    }

    private static class TestingContext
            implements SourceSplitEnumerator.Context<TDengineSourceSplit> {
        private final int parallelism;
        private final Set<Integer> readers;
        private final Map<Integer, List<TDengineSourceSplit>> assignments = new HashMap<>();
        private final List<Integer> finishedReaders = new ArrayList<>();
        private final IllegalStateException failure =
                new IllegalStateException("Assignment failed");
        private int failingReader = -1;

        private TestingContext(int parallelism) {
            this.parallelism = parallelism;
            this.readers = new LinkedHashSet<>();
            for (int i = 0; i < parallelism; i++) {
                readers.add(i);
            }
        }

        @Override
        public int currentParallelism() {
            return parallelism;
        }

        @Override
        public Set<Integer> registeredReaders() {
            return readers;
        }

        @Override
        public void assignSplit(int subtaskId, List<TDengineSourceSplit> splits) {
            if (subtaskId == failingReader) {
                failingReader = -1;
                throw failure;
            }
            assignments.computeIfAbsent(subtaskId, ignored -> new ArrayList<>()).addAll(splits);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            finishedReaders.add(subtask);
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {}

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }

        private int getAssignedSplitCount(int subtaskId) {
            return assignments.getOrDefault(subtaskId, Collections.emptyList()).size();
        }
    }
}
