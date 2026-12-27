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

package org.apache.seatunnel.connectors.seatunnel.kudu.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.connectors.seatunnel.kudu.config.KuduSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.kudu.config.KuduSourceTableConfig;
import org.apache.seatunnel.connectors.seatunnel.kudu.kuduclient.KuduInputFormat;
import org.apache.seatunnel.connectors.seatunnel.kudu.state.KuduSourceState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class KuduSourceSplitEnumeratorTest {

    @Test
    public void shouldBalanceSplitsEvenlyAcrossReaders() throws Exception {
        TestingContext context = new TestingContext(4);
        KuduSourceSplitEnumerator enumerator =
                new KuduSourceSplitEnumerator(context, mockSourceConfig(), null);

        invokeAddPendingSplit(enumerator, buildSplits(10));

        KuduSourceState state = enumerator.snapshotState(1L);
        Map<Integer, List<KuduSourceSplit>> pendingSplits = state.getPendingSplits();

        Assertions.assertEquals(4, pendingSplits.size());
        Assertions.assertEquals(3, pendingSplits.get(0).size());
        Assertions.assertEquals(3, pendingSplits.get(1).size());
        Assertions.assertEquals(2, pendingSplits.get(2).size());
        Assertions.assertEquals(2, pendingSplits.get(3).size());
    }

    @Test
    public void shouldContinueRoundRobinAfterRestore() throws Exception {
        TestingContext context = new TestingContext(3);
        KuduSourceState restoredState =
                new KuduSourceState(Collections.emptyList(), new HashMap<>(), 1);
        KuduSourceSplitEnumerator enumerator =
                new KuduSourceSplitEnumerator(context, mockSourceConfig(), restoredState);

        invokeAddPendingSplit(enumerator, Collections.singletonList(buildSplit(7)));

        KuduSourceState state = enumerator.snapshotState(1L);

        Assertions.assertFalse(state.getPendingSplits().containsKey(0));
        Assertions.assertEquals(1, state.getPendingSplits().get(1).size());
        Assertions.assertFalse(state.getPendingSplits().containsKey(2));
    }

    @Test
    public void shouldReassignReturnedSplitsToOriginalReader() {
        TestingContext context = new TestingContext(3);
        KuduSourceSplitEnumerator enumerator =
                new KuduSourceSplitEnumerator(context, mockSourceConfig(), null);

        enumerator.addSplitsBack(buildSplits(3), 2);

        Assertions.assertEquals(0, context.getAssignedSplitCount(0));
        Assertions.assertEquals(0, context.getAssignedSplitCount(1));
        Assertions.assertEquals(3, context.getAssignedSplitCount(2));

        Assertions.assertTrue(context.getAssignments().containsKey(2));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void shouldStopOnAssignmentFailureAndRetryOnlyPendingSplits(int failingReader)
            throws Exception {
        TestingContext context = new TestingContext(2);
        context.failingReader = failingReader;
        List<KuduSourceSplit> splits = buildSplits(4);
        KuduSourceTableConfig table = Mockito.mock(KuduSourceTableConfig.class);
        Mockito.when(table.getTablePath()).thenReturn(splits.get(0).getTablePath());
        KuduSourceConfig config = mockSourceConfig(table);
        List<KuduSourceSplit> first = List.of(splits.get(0), splits.get(2));
        List<KuduSourceSplit> second = List.of(splits.get(1), splits.get(3));
        Map<Integer, List<KuduSourceSplit>> expected = Map.of(0, first, 1, second);

        try (MockedConstruction<KuduInputFormat> formats =
                Mockito.mockConstruction(KuduInputFormat.class)) {
            KuduSourceSplitEnumerator enumerator = new KuduSourceSplitEnumerator(context, config);
            KuduInputFormat format = formats.constructed().get(0);
            Mockito.when(format.createInputSplits(table)).thenReturn(Set.copyOf(splits));
            enumerator.open();

            Assertions.assertSame(
                    context.failure,
                    Assertions.assertThrows(IllegalStateException.class, enumerator::run));
            Assertions.assertTrue(context.completedReaders.isEmpty());
            Mockito.verify(format).closeInputFormat();
            KuduSourceState state = enumerator.snapshotState(1L);
            Assertions.assertTrue(state.getPendingTables().isEmpty());
            Assertions.assertEquals(
                    failingReader == 0 ? expected : Map.of(1, second), state.getPendingSplits());
            Assertions.assertEquals(
                    failingReader == 0 ? Map.of() : Map.of(0, first), context.getAssignments());

            KuduSourceSplitEnumerator restored =
                    new KuduSourceSplitEnumerator(context, config, state);
            restored.open();
            restored.run();
            Assertions.assertEquals(expected, context.getAssignments());
            Assertions.assertEquals(0, restored.currentUnassignedSplitSize());
            Assertions.assertEquals(List.of(0, 1), context.completedReaders);
        }
    }

    @Test
    void shouldAssignRestoredSplitsBeforeContinuingRoundRobinForPendingTables() throws Exception {
        TestingContext context = new TestingContext(2);
        KuduSourceSplit pending =
                new KuduSourceSplit(TablePath.of("db", null, "previous_table"), 0, new byte[0]);
        List<KuduSourceSplit> discovered = buildSplits(2);
        KuduSourceTableConfig table = Mockito.mock(KuduSourceTableConfig.class);
        Mockito.when(table.getTablePath()).thenReturn(discovered.get(0).getTablePath());
        KuduSourceState state =
                new KuduSourceState(List.of(table.getTablePath()), Map.of(0, List.of(pending)), 1);

        try (MockedConstruction<KuduInputFormat> formats =
                Mockito.mockConstruction(KuduInputFormat.class)) {
            KuduSourceSplitEnumerator restored =
                    new KuduSourceSplitEnumerator(context, mockSourceConfig(table), state);
            Mockito.when(formats.constructed().get(0).createInputSplits(table))
                    .thenAnswer(
                            invocation -> {
                                Assertions.assertEquals(
                                        state.getPendingSplits(), context.getAssignments());
                                Assertions.assertTrue(context.completedReaders.isEmpty());
                                return Set.copyOf(discovered);
                            });
            restored.open();
            restored.run();

            Assertions.assertEquals(
                    Map.of(0, List.of(pending, discovered.get(1)), 1, List.of(discovered.get(0))),
                    context.getAssignments());
            KuduSourceState result = restored.snapshotState(1L);
            Assertions.assertEquals(3, result.getAssignCount());
            Assertions.assertTrue(result.getPendingSplits().isEmpty());
            Assertions.assertTrue(result.getPendingTables().isEmpty());
            Assertions.assertEquals(List.of(0, 1), context.completedReaders);
        }
    }

    @Test
    void shouldPreserveAssignmentFailureWhenClosingTheClientAlsoFails() throws Exception {
        TestingContext context = new TestingContext(1);
        context.failingReader = 0;
        KuduSourceState state = new KuduSourceState(List.of(), Map.of(0, buildSplits(1)), 1);
        RuntimeException closeFailure = new IllegalStateException("Close failed");
        try (MockedConstruction<KuduInputFormat> formats =
                Mockito.mockConstruction(KuduInputFormat.class)) {
            KuduSourceSplitEnumerator enumerator =
                    new KuduSourceSplitEnumerator(context, mockSourceConfig(), state);
            Mockito.doThrow(closeFailure).when(formats.constructed().get(0)).closeInputFormat();
            enumerator.open();

            Assertions.assertSame(
                    context.failure,
                    Assertions.assertThrows(IllegalStateException.class, enumerator::run));
            Assertions.assertArrayEquals(
                    new Throwable[] {closeFailure}, context.failure.getSuppressed());
            Assertions.assertTrue(context.completedReaders.isEmpty());
            Assertions.assertEquals(
                    state.getPendingSplits(), enumerator.snapshotState(1L).getPendingSplits());
        }
    }

    @Test
    void shouldKeepReturnedSplitsPendingWhenReassignmentAndRegistrationFail() throws Exception {
        TestingContext context = new TestingContext(1);
        KuduSourceSplitEnumerator enumerator =
                new KuduSourceSplitEnumerator(context, mockSourceConfig());
        List<KuduSourceSplit> splits = buildSplits(2);
        context.failingReader = 0;
        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        IllegalStateException.class, () -> enumerator.addSplitsBack(splits, 0)));
        Assertions.assertEquals(Map.of(0, splits), enumerator.snapshotState(1L).getPendingSplits());

        context.failingReader = 0;
        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        IllegalStateException.class, () -> enumerator.registerReader(0)));
        Assertions.assertEquals(Map.of(0, splits), enumerator.snapshotState(2L).getPendingSplits());
        Assertions.assertTrue(context.completedReaders.isEmpty());

        enumerator.registerReader(0);
        enumerator.run();
        Assertions.assertEquals(Map.of(0, splits), context.getAssignments());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
        Assertions.assertEquals(List.of(0), context.completedReaders);
    }

    private void invokeAddPendingSplit(
            KuduSourceSplitEnumerator enumerator, List<KuduSourceSplit> splits) throws Exception {
        Method addPendingSplit =
                KuduSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", java.util.Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, splits);
    }

    private List<KuduSourceSplit> buildSplits(int size) {
        List<KuduSourceSplit> splits = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            splits.add(buildSplit(i));
        }
        return splits;
    }

    private KuduSourceSplit buildSplit(int splitId) {
        return new KuduSourceSplit(TablePath.of("db", null, "table"), splitId, new byte[0]);
    }

    private KuduSourceConfig mockSourceConfig(KuduSourceTableConfig... tables) {
        KuduSourceConfig config = Mockito.mock(KuduSourceConfig.class);
        Mockito.when(config.getTableConfigList()).thenReturn(List.of(tables));
        return config;
    }

    private static class TestingContext implements SourceSplitEnumerator.Context<KuduSourceSplit> {
        private final int parallelism;
        private final Set<Integer> readers;
        private final Map<Integer, List<KuduSourceSplit>> assignments = new HashMap<>();
        private final List<Integer> completedReaders = new ArrayList<>();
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
        public void assignSplit(int subtaskId, List<KuduSourceSplit> splits) {
            if (subtaskId == failingReader && !splits.isEmpty()) {
                failingReader = -1;
                throw failure;
            }
            assignments.computeIfAbsent(subtaskId, ignored -> new ArrayList<>()).addAll(splits);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            completedReaders.add(subtask);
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

        private Map<Integer, List<KuduSourceSplit>> getAssignments() {
            return assignments;
        }
    }
}
