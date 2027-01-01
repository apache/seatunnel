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

package org.apache.seatunnel.connectors.seatunnel.typesense.source;

import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.typesense.dto.SourceCollectionInfo;
import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

class TypesenseSourceSplitEnumeratorTest {

    @Test
    void addPendingSplitShouldAssignSplitsRoundRobin() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new HashSet<>(Arrays.asList(0, 1)));
        TypesenseSourceSplitEnumerator enumerator =
                new TypesenseSourceSplitEnumerator(context, null, null);

        invokeAddPendingSplit(
                enumerator, Arrays.asList(newSplit("a"), newSplit("c"), newSplit("e")));
        enumerator.registerReader(0);

        Assertions.assertEquals(2, context.getAssignedSplits(0).size());
        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void addSplitsBackShouldReturnSplitsToOriginalReader() {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new HashSet<>(Arrays.asList(0, 1)));
        TypesenseSourceSplitEnumerator enumerator =
                new TypesenseSourceSplitEnumerator(context, null, null);

        enumerator.addSplitsBack(
                Arrays.asList(newSplit("a"), newSplit("c"), newSplit("e"), newSplit("g")), 0);

        Assertions.assertEquals(4, context.getAssignedSplits(0).size());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void snapshotStateShouldKeepAssignCountAcrossRestore() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new HashSet<>(Arrays.asList(0, 1)));
        TypesenseSourceSplitEnumerator enumerator =
                new TypesenseSourceSplitEnumerator(context, null, null);

        invokeAddPendingSplit(
                enumerator, Arrays.asList(newSplit("a"), newSplit("b"), newSplit("c")));
        TypesenseSourceState snapshot = enumerator.snapshotState(1L);

        Assertions.assertEquals(3, snapshot.getAssignCount());

        TypesenseSourceSplitEnumerator restored =
                new TypesenseSourceSplitEnumerator(context, snapshot, null);
        invokeAddPendingSplit(restored, Collections.singletonList(newSplit("d")));
        TypesenseSourceState restoredSnapshot = restored.snapshotState(2L);

        Assertions.assertEquals(4, restoredSnapshot.getAssignCount());
    }

    @Test
    void runShouldRetryFailedAssignmentBeforeSignalingCompletion() throws Exception {
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, Set.of(0));
        ReadonlyConfig config = booksConfig();
        TypesenseSourceSplitEnumerator enumerator =
                new TypesenseSourceSplitEnumerator(context, config);
        RuntimeException failure = context.failNextAssignment(0);

        Assertions.assertSame(
                failure, Assertions.assertThrows(RuntimeException.class, enumerator::run));
        Assertions.assertTrue(context.completedReaders.isEmpty());
        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
        TypesenseSourceSplit pending = enumerator.snapshotState(1L).getPendingSplit().get(0).get(0);
        Assertions.assertEquals("books", pending.splitId());

        enumerator.run();

        assertSplits(List.of(pending), context.getAssignedSplits(0));
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
        Assertions.assertEquals(List.of(0), context.completedReaders);
    }

    @Test
    void restoreShouldRetryOnlyUnassignedSplitsAfterPartialFailure() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new LinkedHashSet<>(Arrays.asList(0, 1)));
        TypesenseSourceSplit first = newSplit("a");
        List<TypesenseSourceSplit> remaining = Arrays.asList(newSplit("b"), newSplit("c"));
        TypesenseSourceState state =
                new TypesenseSourceState(false, Map.of(0, List.of(first), 1, remaining));
        TypesenseSourceSplitEnumerator enumerator =
                new TypesenseSourceSplitEnumerator(context, state, null);
        RuntimeException failure = context.failNextAssignment(1);

        Assertions.assertSame(
                failure, Assertions.assertThrows(RuntimeException.class, enumerator::run));
        assertSplits(List.of(first), context.getAssignedSplits(0));
        Assertions.assertTrue(context.completedReaders.isEmpty());
        TypesenseSourceState snapshot = enumerator.snapshotState(1L);
        Assertions.assertEquals(Set.of(1), snapshot.getPendingSplit().keySet());
        assertSplits(remaining, snapshot.getPendingSplit().get(1));

        TypesenseSource source = new TypesenseSource(booksConfig());
        SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> restored =
                source.restoreEnumerator(context, snapshot);
        restored.run();

        assertSplits(List.of(first), context.getAssignedSplits(0));
        assertSplits(remaining, context.getAssignedSplits(1));
        Assertions.assertEquals(0, restored.currentUnassignedSplitSize());
        Assertions.assertEquals(List.of(0, 1), context.completedReaders);
    }

    @Test
    void restoreShouldReassignPendingSplitsWhenParallelismDecreases() throws Exception {
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, Set.of(0));
        TypesenseSourceSplit split = newSplit("books");
        split.getSourceCollectionInfo().setOffset(10);
        TypesenseSourceState state = new TypesenseSourceState(false, Map.of(1, List.of(split)), 1);
        TypesenseSourceSplitEnumerator restored =
                new TypesenseSourceSplitEnumerator(context, state, null);

        restored.registerReader(0);
        restored.run();

        assertSplits(List.of(split), context.getAssignedSplits(0));
        Assertions.assertEquals(0, restored.currentUnassignedSplitSize());
        Assertions.assertEquals(List.of(0), context.completedReaders);
    }

    @Test
    void returnedSplitShouldKeepReaderProgressAfterScaleDown() throws Exception {
        Set<Integer> readers = new HashSet<>();
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, readers);
        TypesenseSourceState state =
                new TypesenseSourceState(false, Map.of(1, List.of(newSplit("books"))));
        TypesenseSourceSplitEnumerator restored =
                new TypesenseSourceSplitEnumerator(context, state, null);
        TypesenseSourceSplit returned = newSplit("books");
        returned.getSourceCollectionInfo().setOffset(10);

        restored.addSplitsBack(List.of(returned), 1);
        readers.add(0);
        restored.registerReader(0);
        restored.run();

        Assertions.assertEquals(List.of(returned), context.getAssignedSplits(0));
        Assertions.assertEquals(0, restored.currentUnassignedSplitSize());
        Assertions.assertEquals(List.of(0), context.completedReaders);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void lateReturnShouldOnlyBeAcceptedByAReplacementReader(boolean replaceReader)
            throws Exception {
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, Set.of(0));
        TypesenseSourceState state =
                new TypesenseSourceState(false, Map.of(0, List.of(newSplit("books"))));
        TypesenseSourceSplitEnumerator restored =
                new TypesenseSourceSplitEnumerator(context, state, null);
        context.reader = newReader();
        restored.registerReader(0);
        restored.run();

        TypesenseSourceSplit returned = newSplit("books");
        returned.getSourceCollectionInfo().setOffset(10);
        if (replaceReader) {
            context.reader = newReader();
        }
        restored.registerReader(0);
        if (replaceReader) {
            restored.addSplitsBack(List.of(returned), 0);
            Assertions.assertEquals(List.of(returned), context.reader.snapshotState(2L));
            Assertions.assertEquals(0, restored.currentUnassignedSplitSize());
        } else {
            Assertions.assertThrows(
                    TypesenseConnectorException.class,
                    () -> restored.addSplitsBack(List.of(returned), 0));
            Assertions.assertEquals(1, context.reader.snapshotState(2L).size());
            Assertions.assertEquals(1, restored.currentUnassignedSplitSize());
        }
        Assertions.assertEquals(List.of(0), context.completedReaders);
    }

    @Test
    void restoredSplitShouldWaitForReplacementWhenOldReaderIsStillRegistered() throws Exception {
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, Set.of(0));
        TypesenseSourceSplitEnumerator enumerator =
                new TypesenseSourceSplitEnumerator(context, booksConfig());
        context.reader = newReader();
        enumerator.registerReader(0);
        enumerator.run();

        // Zeta restores the replacement's splits before updating the registered worker address.
        TypesenseSourceSplit returned = newSplit("books");
        enumerator.addSplitsBack(List.of(returned), 0);
        Assertions.assertEquals(1, context.getAssignedSplits(0).size());
        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());

        context.reader = newReader();
        enumerator.registerReader(0);
        Assertions.assertEquals(List.of(returned), context.reader.snapshotState(2L));
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void rejectedBatchShouldNotMarkOtherSplitsAsDelivered() throws Exception {
        TypesenseSourceReader reader = newReader();
        TypesenseSourceSplit first = newSplit("first");
        TypesenseSourceSplit second = newSplit("second");
        reader.addSplits(List.of(first));

        Assertions.assertThrows(
                TypesenseConnectorException.class, () -> reader.addSplits(List.of(second, first)));
        Assertions.assertEquals(List.of(first), reader.snapshotState(1L));
        reader.addSplits(List.of(second));
        Assertions.assertEquals(List.of(first, second), reader.snapshotState(2L));
    }

    private static TypesenseSourceReader newReader() {
        return new TypesenseSourceReader(
                null,
                booksConfig(),
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE}));
    }

    @Test
    void checkpointShouldRetainFailedSplitsAcrossReturnsAndRetries() throws Exception {
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, Set.of(0));
        TypesenseSource source = new TypesenseSource(booksConfig());
        SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> enumerator =
                source.createEnumerator(context);
        RuntimeException failure = context.failNextAssignment(0);
        Assertions.assertSame(
                failure, Assertions.assertThrows(RuntimeException.class, enumerator::run));

        TypesenseSourceState snapshot = enumerator.snapshotState(1L);
        // Returning another split appends to the same reader's list and retries delivery.
        enumerator.addSplitsBack(List.of(newSplit("returned")), 0);
        Assertions.assertEquals(2, context.getAssignedSplits(0).size());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());

        context.getAssignedSplits(0).get(0).getSourceCollectionInfo().setOffset(10);
        byte[] bytes = source.getEnumeratorStateSerializer().serialize(snapshot);
        TestingEnumeratorContext restoredContext = new TestingEnumeratorContext(1, Set.of(0));
        SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> restored =
                source.restoreEnumerator(
                        restoredContext, source.getEnumeratorStateSerializer().deserialize(bytes));
        restored.registerReader(0);
        restored.run();

        Assertions.assertEquals(1, restoredContext.getAssignedSplits(0).size());
        Assertions.assertEquals("books", restoredContext.getAssignedSplits(0).get(0).splitId());
        Assertions.assertEquals(
                0,
                restoredContext.getAssignedSplits(0).get(0).getSourceCollectionInfo().getOffset());
        Assertions.assertEquals(List.of(0), restoredContext.completedReaders);
    }

    @Test
    void restoreShouldDistinguishLegacyHandoffsFromCompletedAssignments() throws Exception {
        // Serialized by the old enumerator after removing the split but before delivery.
        byte[] legacy =
                Base64.getDecoder()
                        .decode(
                                "rO0ABXNyAE9vcmcuYXBhY2hlLnNlYXR1bm5lbC5jb25uZWN0b3JzLnNlYXR1bm5lbC50eXBl"
                                        + "c2Vuc2Uuc291cmNlLlR5cGVzZW5zZVNvdXJjZVN0YXRlxRyu8k1UMiACAANJAAthc3NpZ25D"
                                        + "b3VudFoAD3Nob3VsZEVudW1lcmF0ZUwADHBlbmRpbmdTcGxpdHQAD0xqYXZhL3V0aWwvTWFw"
                                        + "O3hwAAAAAQBzcgARamF2YS51dGlsLkhhc2hNYXAFB9rBwxZg0QMAAkYACmxvYWRGYWN0b3JJ"
                                        + "AAl0aHJlc2hvbGR4cD9AAAAAAAAAdwgAAAAQAAAAAHg=");
        TypesenseSource source = new TypesenseSource(booksConfig());
        Serializer<TypesenseSourceState> serializer = source.getEnumeratorStateSerializer();
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, Set.of(0));
        SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> restored =
                source.restoreEnumerator(context, serializer.deserialize(legacy));
        restored.run();
        Assertions.assertEquals(1, context.getAssignedSplits(0).size());
        Assertions.assertEquals("books", context.getAssignedSplits(0).get(0).splitId());

        TestingEnumeratorContext withReaderState = new TestingEnumeratorContext(1, Set.of(0));
        SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> withReturnedSplit =
                source.restoreEnumerator(withReaderState, serializer.deserialize(legacy));
        withReturnedSplit.addSplitsBack(context.getAssignedSplits(0), 0);
        withReturnedSplit.run();
        Assertions.assertEquals(context.getAssignedSplits(0), withReaderState.getAssignedSplits(0));

        // The old live map could gain a split after the enumeration flag was captured.
        TypesenseSourceState staleFlag =
                new TypesenseSourceState(true, Map.of(0, context.getAssignedSplits(0)));
        TestingEnumeratorContext withPending = new TestingEnumeratorContext(1, Set.of(0));
        SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> pending =
                source.restoreEnumerator(withPending, staleFlag);
        pending.registerReader(0);
        pending.run();
        Assertions.assertEquals(1, withPending.getAssignedSplits(0).size());

        TypesenseSourceState completed = restored.snapshotState(2L);
        TestingEnumeratorContext next = new TestingEnumeratorContext(1, Set.of(0));
        source.restoreEnumerator(next, serializer.deserialize(serializer.serialize(completed)))
                .run();
        Assertions.assertTrue(next.getAssignedSplits(0).isEmpty());
        Assertions.assertEquals(List.of(0), next.completedReaders);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void restoreShouldPreferReaderProgressWhenBothSnapshotsContainTheSplit(boolean registerFirst)
            throws Exception {
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, Set.of(0));
        TypesenseSource source = new TypesenseSource(booksConfig());
        SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> enumerator =
                source.createEnumerator(context);
        context.failNextAssignment(0);
        Assertions.assertThrows(IllegalStateException.class, enumerator::run);

        // The reader may process its barrier after the enumerator has retried delivery.
        TypesenseSourceState snapshot = enumerator.snapshotState(1L);
        enumerator.run();
        TypesenseSourceSplit delivered = context.getAssignedSplits(0).get(0);
        TypesenseSourceSplit readerSplit =
                source.getSplitSerializer()
                        .deserialize(source.getSplitSerializer().serialize(delivered));
        readerSplit.getSourceCollectionInfo().setOffset(10);

        Set<Integer> readers = new HashSet<>();
        TestingEnumeratorContext next = new TestingEnumeratorContext(1, readers);
        SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> restored =
                source.restoreEnumerator(next, snapshot);
        if (registerFirst) {
            readers.add(0);
            restored.registerReader(0);
            restored.addSplitsBack(List.of(readerSplit), 0);
        } else {
            restored.addSplitsBack(List.of(readerSplit), 0);
            Assertions.assertEquals(1, restored.currentUnassignedSplitSize());
            readers.add(0);
            restored.registerReader(0);
        }
        restored.run();

        Assertions.assertEquals(List.of(readerSplit), next.getAssignedSplits(0));
        Assertions.assertEquals(List.of(0), next.completedReaders);
    }

    @Test
    void registerReaderShouldKeepFailedAssignmentForRetry() throws Exception {
        Set<Integer> readers = new HashSet<>();
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, readers);
        TypesenseSourceSplit split = newSplit("a");
        TypesenseSourceSplitEnumerator enumerator =
                new TypesenseSourceSplitEnumerator(context, null);
        enumerator.addSplitsBack(List.of(split), 0);
        readers.add(0);
        RuntimeException failure = context.failNextAssignment(0);

        Assertions.assertSame(
                failure,
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.registerReader(0)));
        Assertions.assertTrue(context.completedReaders.isEmpty());
        assertSplits(List.of(split), enumerator.snapshotState(1L).getPendingSplit().get(0));

        enumerator.registerReader(0);
        enumerator.run();

        Assertions.assertEquals(List.of(split), context.getAssignedSplits(0));
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
        Assertions.assertEquals(List.of(0), context.completedReaders);
    }

    @Test
    void returnedSplitsShouldWaitForReaderRegistration() throws Exception {
        Set<Integer> readers = new HashSet<>(Set.of(0));
        TestingEnumeratorContext context = new TestingEnumeratorContext(2, readers);
        List<TypesenseSourceSplit> pending = List.of(newSplit("a"));
        List<TypesenseSourceSplit> returned = List.of(newSplit("b"));
        TypesenseSourceSplitEnumerator enumerator =
                new TypesenseSourceSplitEnumerator(
                        context, new TypesenseSourceState(false, Map.of(0, pending)), null);

        enumerator.addSplitsBack(returned, 1);

        Assertions.assertTrue(context.getAssignedSplits(1).isEmpty());
        TypesenseSourceState snapshot = enumerator.snapshotState(1L);
        assertSplits(pending, snapshot.getPendingSplit().get(0));
        assertSplits(returned, snapshot.getPendingSplit().get(1));
        readers.add(1);
        enumerator.registerReader(1);
        enumerator.run();

        assertSplits(pending, context.getAssignedSplits(0));
        Assertions.assertEquals(returned, context.getAssignedSplits(1));
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void addSplitsBackShouldKeepFailedReassignmentForOriginalReader() throws Exception {
        TestingEnumeratorContext context = new TestingEnumeratorContext(2, Set.of(0, 1));
        TypesenseSourceSplitEnumerator enumerator =
                new TypesenseSourceSplitEnumerator(
                        context, new TypesenseSourceState(false, Map.of()), null);
        List<TypesenseSourceSplit> returned = List.of(newSplit("a"), newSplit("b"));
        RuntimeException failure = context.failNextAssignment(1);

        Assertions.assertSame(
                failure,
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.addSplitsBack(returned, 1)));
        Assertions.assertTrue(context.completedReaders.isEmpty());
        assertSplits(returned, enumerator.snapshotState(1L).getPendingSplit().get(1));

        enumerator.run();

        Assertions.assertEquals(returned, context.getAssignedSplits(1));
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
        Assertions.assertEquals(2, context.completedReaders.size());
        Assertions.assertTrue(context.completedReaders.containsAll(context.registeredReaders()));
    }

    private static ReadonlyConfig booksConfig() {
        return ReadonlyConfig.fromMap(Map.of("collection", "books", "query", "*"));
    }

    private static void assertSplits(
            List<TypesenseSourceSplit> expected, List<TypesenseSourceSplit> actual) {
        Assertions.assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            Assertions.assertEquals(expected.get(i).splitId(), actual.get(i).splitId());
            Assertions.assertEquals(
                    expected.get(i).getSourceCollectionInfo(),
                    actual.get(i).getSourceCollectionInfo());
        }
    }

    private static TypesenseSourceSplit newSplit(String splitId) {
        return new TypesenseSourceSplit(
                splitId, new SourceCollectionInfo("collection-" + splitId, "*", 0, 0, 10));
    }

    private static void invokeAddPendingSplit(
            TypesenseSourceSplitEnumerator enumerator, Collection<TypesenseSourceSplit> splits)
            throws Exception {
        Method addPendingSplit =
                TypesenseSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, splits);
    }

    private static class TestingEnumeratorContext
            implements SourceSplitEnumerator.Context<TypesenseSourceSplit> {
        private final int parallelism;
        private final Set<Integer> registeredReaders;
        private final Map<Integer, List<TypesenseSourceSplit>> assignedSplitsByReader =
                new HashMap<>();
        private final List<Integer> completedReaders = new ArrayList<>();
        private TypesenseSourceReader reader;
        private int failingReader = -1;
        private RuntimeException assignmentFailure;
        private final MetricsContext metricsContext = new AbstractMetricsContext() {};
        private final EventListener eventListener =
                new EventListener() {
                    @Override
                    public void onEvent(Event event) {
                        // no-op
                    }
                };

        private TestingEnumeratorContext(int parallelism, Set<Integer> registeredReaders) {
            this.parallelism = parallelism;
            this.registeredReaders = registeredReaders;
        }

        private RuntimeException failNextAssignment(int reader) {
            failingReader = reader;
            assignmentFailure = new IllegalStateException("Assignment failed for reader " + reader);
            return assignmentFailure;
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
        public void assignSplit(int subtaskId, List<TypesenseSourceSplit> splits) {
            if (subtaskId == failingReader && !splits.isEmpty()) {
                failingReader = -1;
                throw assignmentFailure;
            }
            if (reader != null) {
                reader.addSplits(splits);
            }
            assignedSplitsByReader
                    .computeIfAbsent(subtaskId, ignored -> new ArrayList<>())
                    .addAll(splits);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            completedReaders.add(subtask);
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {}

        @Override
        public MetricsContext getMetricsContext() {
            return metricsContext;
        }

        @Override
        public EventListener getEventListener() {
            return eventListener;
        }

        private List<TypesenseSourceSplit> getAssignedSplits(int subtaskId) {
            return assignedSplitsByReader.getOrDefault(subtaskId, Collections.emptyList());
        }
    }
}
