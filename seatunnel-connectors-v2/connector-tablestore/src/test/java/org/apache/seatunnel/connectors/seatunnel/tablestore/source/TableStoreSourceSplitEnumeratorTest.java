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

package org.apache.seatunnel.connectors.seatunnel.tablestore.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.tablestore.config.TableStoreConfig;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

class TableStoreSourceSplitEnumeratorTest {

    @Test
    void runShouldPropagateAssignmentFailureAndKeepSplitsPending() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new LinkedHashSet<>(Arrays.asList(0, 1)));
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(context, twoTableConfig());
        RuntimeException failure = context.failNextAssignment(1);

        Assertions.assertSame(
                failure, Assertions.assertThrows(RuntimeException.class, enumerator::run));
        Assertions.assertEquals(1, context.assignedSplits(0).size());
        Assertions.assertTrue(context.assignedSplits(1).isEmpty());
        Assertions.assertTrue(context.completedReaders.isEmpty());
        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
        Map<Integer, List<TableStoreSourceSplit>> pending =
                enumerator.snapshotState(1L).getPendingSplits();
        Assertions.assertEquals(Collections.singleton(1), pending.keySet());
        Assertions.assertEquals("users", pending.get(1).get(0).getTableName());

        enumerator.run();

        Assertions.assertEquals(1, context.assignedSplits(0).size());
        Assertions.assertEquals(1, context.assignedSplits(1).size());
        Assertions.assertEquals("users", context.assignedSplits(1).get(0).getTableName());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void addSplitsBackShouldNotSignalNoMoreSplitsWhenAssignmentFails() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(
                        context, null, new TableStoreSourceState(false, new HashMap<>()));
        RuntimeException failure = context.failNextAssignment(0);

        Assertions.assertSame(
                failure,
                Assertions.assertThrows(
                        RuntimeException.class,
                        () ->
                                enumerator.addSplitsBack(
                                        Collections.singletonList(split(0, "orders")), 0)));
        Assertions.assertTrue(context.completedReaders.isEmpty());
        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());

        enumerator.registerReader(0);

        Assertions.assertEquals(1, context.assignedSplits(0).size());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void addSplitsBackShouldDeferAssignmentUntilReaderRegisters() throws Exception {
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, Collections.emptySet());
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(
                        context, null, new TableStoreSourceState(false, new HashMap<>()));

        enumerator.addSplitsBack(Collections.singletonList(split(0, "orders")), 0);

        Assertions.assertTrue(context.assignedSplits(0).isEmpty());
        Assertions.assertTrue(context.completedReaders.isEmpty());
        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());

        context.registeredReaders.add(0);
        enumerator.registerReader(0);

        Assertions.assertEquals(1, context.assignedSplits(0).size());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void restoreShouldRemapPendingSplitsAndCountSplitsNotReaders() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new LinkedHashSet<>(Arrays.asList(0, 1)));
        Map<Integer, List<TableStoreSourceSplit>> pending = new HashMap<>();
        pending.put(3, Arrays.asList(split(1, "users"), split(3, "items")));
        pending.put(0, Collections.singletonList(split(0, "orders")));
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(
                        context, null, new TableStoreSourceState(false, pending));

        Assertions.assertEquals(3, enumerator.currentUnassignedSplitSize());
        TableStoreSourceState snapshot = enumerator.snapshotState(1L);

        enumerator.run();

        Assertions.assertEquals(1, context.assignedSplits(0).size());
        Assertions.assertEquals(2, context.assignedSplits(1).size());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
        // The snapshot taken before the assignment still holds the pending splits.
        Assertions.assertEquals(1, snapshot.getPendingSplits().get(0).size());
        Assertions.assertEquals(2, snapshot.getPendingSplits().get(1).size());
        // The restored state passed to the constructor is not mutated either.
        Assertions.assertEquals(2, pending.get(3).size());
    }

    private TableStoreConfig twoTableConfig() {
        TableStoreConfig config = new TableStoreConfig();
        config.setTable("orders,users");
        config.setPrimaryKeys(Arrays.asList("id", "id"));
        return config;
    }

    private TableStoreSourceSplit split(int splitId, String tableName) {
        return new TableStoreSourceSplit(splitId, tableName, "id");
    }

    private static class TestingEnumeratorContext
            implements SourceSplitEnumerator.Context<TableStoreSourceSplit> {

        private final int parallelism;
        private final Set<Integer> registeredReaders;
        private final Map<Integer, List<TableStoreSourceSplit>> assigned = new HashMap<>();
        private final List<Integer> completedReaders = new ArrayList<>();
        private final Map<Integer, RuntimeException> failures = new HashMap<>();

        private TestingEnumeratorContext(int parallelism, Set<Integer> registeredReaders) {
            this.parallelism = parallelism;
            this.registeredReaders = new LinkedHashSet<>(registeredReaders);
        }

        private RuntimeException failNextAssignment(int reader) {
            RuntimeException failure = new RuntimeException("assignment failed");
            failures.put(reader, failure);
            return failure;
        }

        private List<TableStoreSourceSplit> assignedSplits(int reader) {
            return assigned.getOrDefault(reader, Collections.emptyList());
        }

        @Override
        public int currentParallelism() {
            return parallelism;
        }

        @Override
        public Set<Integer> registeredReaders() {
            return registeredReaders;
        }

        @Override
        public void assignSplit(int subtaskId, List<TableStoreSourceSplit> splits) {
            RuntimeException failure = failures.remove(subtaskId);
            if (failure != null) {
                throw failure;
            }
            assigned.computeIfAbsent(subtaskId, k -> new ArrayList<>()).addAll(splits);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            completedReaders.add(subtask);
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent sourceEvent) {}

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }
    }
}
