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

package org.apache.seatunnel.connectors.seatunnel.elasticsearch.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;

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

public class ElasticsearchSourceSplitEnumeratorTest {

    @Test
    public void shouldBalanceSplitsEvenlyAcrossReaders() throws Exception {
        TestingContext context = new TestingContext(4);
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, null, Collections.emptyList());

        addPendingSplits(enumerator, buildSplits(10));

        ElasticsearchSourceState state = enumerator.snapshotState(1L);
        Map<Integer, List<ElasticsearchSourceSplit>> pendingSplits = state.getPendingSplit();

        Assertions.assertEquals(4, pendingSplits.size());
        Assertions.assertEquals(3, pendingSplits.get(0).size());
        Assertions.assertEquals(3, pendingSplits.get(1).size());
        Assertions.assertEquals(2, pendingSplits.get(2).size());
        Assertions.assertEquals(2, pendingSplits.get(3).size());
    }

    @Test
    public void shouldReassignReturnedSplitsToOriginalReader() throws Exception {
        TestingContext context = new TestingContext(3);
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, null, Collections.emptyList());

        enumerator.addSplitsBack(buildSplits(3), 2);

        Assertions.assertEquals(0, context.getAssignedSplitCount(0));
        Assertions.assertEquals(0, context.getAssignedSplitCount(1));
        Assertions.assertEquals(3, context.getAssignedSplitCount(2));

        ElasticsearchSourceState state = enumerator.snapshotState(1L);
        Assertions.assertTrue(state.getPendingSplit().isEmpty());
    }

    @Test
    public void shouldRetryAllSplitsAfterFirstAssignmentFails() throws Exception {
        TestingContext context = new TestingContext(2);
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, null, Collections.emptyList());
        List<ElasticsearchSourceSplit> splits = buildSplits(4);
        addPendingSplits(enumerator, splits);
        context.failingReader = 0;

        Assertions.assertSame(
                context.failure, Assertions.assertThrows(RuntimeException.class, enumerator::run));
        Assertions.assertTrue(context.completedReaders.isEmpty());
        Assertions.assertTrue(context.assignments.isEmpty());
        Map<Integer, List<ElasticsearchSourceSplit>> expected = new HashMap<>();
        expected.put(0, Arrays.asList(splits.get(0), splits.get(2)));
        expected.put(1, Arrays.asList(splits.get(1), splits.get(3)));
        Assertions.assertEquals(expected, enumerator.snapshotState(1L).getPendingSplit());

        context.failingReader = -1;
        enumerator.run();
        Assertions.assertEquals(expected, context.assignments);
        Assertions.assertEquals(Arrays.asList(0, 1), context.completedReaders);
        Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
    }

    @Test
    public void shouldRestoreOnlyUnassignedSplitsAfterPartialSuccess() throws Exception {
        TestingContext context = new TestingContext(2);
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, null, Collections.emptyList());
        List<ElasticsearchSourceSplit> splits = buildSplits(2);
        addPendingSplits(enumerator, splits);
        context.failingReader = 1;

        Assertions.assertSame(
                context.failure, Assertions.assertThrows(RuntimeException.class, enumerator::run));
        Assertions.assertTrue(context.completedReaders.isEmpty());
        Assertions.assertEquals(
                Collections.singletonList(splits.get(0)), context.assignments.get(0));
        ElasticsearchSourceState state = enumerator.snapshotState(1L);
        Assertions.assertFalse(state.isShouldEnumerate());
        Assertions.assertEquals(
                Collections.singletonMap(1, Collections.singletonList(splits.get(1))),
                state.getPendingSplit());

        context.failingReader = -1;
        ElasticsearchSourceSplitEnumerator restored =
                new ElasticsearchSourceSplitEnumerator(
                        context, state, null, Collections.emptyList());
        restored.run();
        Assertions.assertEquals(
                Collections.singletonList(splits.get(0)), context.assignments.get(0));
        Assertions.assertEquals(
                Collections.singletonList(splits.get(1)), context.assignments.get(1));
        Assertions.assertEquals(Arrays.asList(0, 1), context.completedReaders);
        Assertions.assertTrue(restored.snapshotState(2L).getPendingSplit().isEmpty());
    }

    @Test
    public void shouldDeferReturnedSplitsUntilReaderRegisters() throws Exception {
        TestingContext context = new TestingContext(2);
        context.readers.remove(1);
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, null, Collections.emptyList());
        List<ElasticsearchSourceSplit> splits = buildSplits(2);

        enumerator.addSplitsBack(splits, 1);
        Assertions.assertTrue(context.assignments.isEmpty());
        Assertions.assertEquals(
                Collections.singletonMap(1, splits),
                enumerator.snapshotState(1L).getPendingSplit());

        context.readers.add(1);
        enumerator.registerReader(1);
        Assertions.assertEquals(Collections.singletonMap(1, splits), context.assignments);
        Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
        Assertions.assertTrue(context.completedReaders.isEmpty());

        enumerator.run();
        Assertions.assertEquals(Collections.singletonMap(1, splits), context.assignments);
        Assertions.assertEquals(Arrays.asList(0, 1), context.completedReaders);
    }

    @Test
    public void shouldKeepReturnedSplitsOnceAcrossFailedReaderRegistration() throws Exception {
        TestingContext context = new TestingContext(1);
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, null, Collections.emptyList());
        List<ElasticsearchSourceSplit> splits = buildSplits(2);
        context.failingReader = 0;

        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.addSplitsBack(splits, 0)));
        Assertions.assertEquals(
                Collections.singletonMap(0, splits),
                enumerator.snapshotState(1L).getPendingSplit());
        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.registerReader(0)));
        Assertions.assertEquals(
                Collections.singletonMap(0, splits),
                enumerator.snapshotState(2L).getPendingSplit());
        Assertions.assertTrue(context.completedReaders.isEmpty());

        context.failingReader = -1;
        enumerator.registerReader(0);
        enumerator.run();
        Assertions.assertEquals(Collections.singletonMap(0, splits), context.assignments);
        Assertions.assertEquals(Collections.singletonList(0), context.completedReaders);
        Assertions.assertTrue(enumerator.snapshotState(3L).getPendingSplit().isEmpty());
    }

    private void addPendingSplits(
            ElasticsearchSourceSplitEnumerator enumerator, List<ElasticsearchSourceSplit> splits)
            throws Exception {
        Method addPendingSplit =
                ElasticsearchSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", java.util.Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, splits);
    }

    private List<ElasticsearchSourceSplit> buildSplits(int size) {
        List<ElasticsearchSourceSplit> splits = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            splits.add(new ElasticsearchSourceSplit("split-" + i, null));
        }
        return splits;
    }

    private static class TestingContext
            implements SourceSplitEnumerator.Context<ElasticsearchSourceSplit> {
        private final int parallelism;
        private final Set<Integer> readers;
        private final Map<Integer, List<ElasticsearchSourceSplit>> assignments = new HashMap<>();
        private final List<Integer> completedReaders = new ArrayList<>();
        private final RuntimeException failure = new RuntimeException("split assignment failed");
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
        public void assignSplit(int subtaskId, List<ElasticsearchSourceSplit> splits) {
            if (subtaskId == failingReader && !splits.isEmpty()) {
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
    }
}
