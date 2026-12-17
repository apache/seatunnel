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
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class ElasticsearchSourceSplitEnumeratorTest {

    @Test
    public void shouldBalanceSplitsEvenlyAcrossReaders() throws Exception {
        TestingContext context = new TestingContext(4);
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, null, Collections.emptyList());

        Method addPendingSplit =
                ElasticsearchSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", java.util.Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, buildSplits(10));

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
    public void concurrentSnapshotWaitsForSuccessfulAssignSplitAndSeesEmptyPendingState()
            throws Exception {
        TestingContext context = new TestingContext(1);
        CountDownLatch assignmentEntered = new CountDownLatch(1);
        CountDownLatch releaseAssignment = new CountDownLatch(1);
        context.setAssignLatch(assignmentEntered, releaseAssignment);

        ElasticsearchSourceState initialState =
                new ElasticsearchSourceState(
                        false,
                        Collections.singletonMap(
                                0,
                                Collections.singletonList(
                                        new ElasticsearchSourceSplit("s0", null))));
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(
                        context, initialState, null, Collections.emptyList());

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> assignFuture = executor.submit(enumerator::run);
            Assertions.assertTrue(assignmentEntered.await(5, TimeUnit.SECONDS));

            CountDownLatch snapshotStarted = new CountDownLatch(1);
            CountDownLatch snapshotDone = new CountDownLatch(1);
            AtomicReference<Thread> snapshotThread = new AtomicReference<>();
            Future<ElasticsearchSourceState> snapshotFuture =
                    executor.submit(
                            () -> {
                                snapshotThread.set(Thread.currentThread());
                                snapshotStarted.countDown();
                                ElasticsearchSourceState state = enumerator.snapshotState(1L);
                                snapshotDone.countDown();
                                return state;
                            });

            Assertions.assertTrue(snapshotStarted.await(5, TimeUnit.SECONDS));
            awaitThreadBlocked(snapshotThread.get());
            Assertions.assertEquals(1, snapshotDone.getCount());
            releaseAssignment.countDown();
            assignFuture.get(5, TimeUnit.SECONDS);

            ElasticsearchSourceState snapshot = snapshotFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(snapshot.getPendingSplit().isEmpty());
            Assertions.assertEquals(
                    Collections.singletonList("s0"), toSplitIds(context.getAssignedSplits(0)));
            Assertions.assertEquals(Collections.singletonList(0), context.completedReaders);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void concurrentSnapshotPreservesPendingBatchAndPropagatesErrorOnFailure()
            throws Exception {
        TestingContext context = new TestingContext(1);
        CountDownLatch assignmentEntered = new CountDownLatch(1);
        CountDownLatch releaseAssignment = new CountDownLatch(1);
        context.setAssignLatch(assignmentEntered, releaseAssignment);
        context.failingReader = 0;

        ElasticsearchSourceState initialState =
                new ElasticsearchSourceState(
                        false,
                        Collections.singletonMap(
                                0,
                                Collections.singletonList(
                                        new ElasticsearchSourceSplit("s0", null))));
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(
                        context, initialState, null, Collections.emptyList());

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Throwable> runFailure =
                    executor.submit(
                            () -> {
                                try {
                                    enumerator.run();
                                    return null;
                                } catch (Throwable t) {
                                    return t;
                                }
                            });
            Assertions.assertTrue(assignmentEntered.await(5, TimeUnit.SECONDS));

            CountDownLatch snapshotStarted = new CountDownLatch(1);
            CountDownLatch snapshotDone = new CountDownLatch(1);
            AtomicReference<Thread> snapshotThread = new AtomicReference<>();
            Future<ElasticsearchSourceState> snapshotFuture =
                    executor.submit(
                            () -> {
                                snapshotThread.set(Thread.currentThread());
                                snapshotStarted.countDown();
                                ElasticsearchSourceState state = enumerator.snapshotState(1L);
                                snapshotDone.countDown();
                                return state;
                            });

            Assertions.assertTrue(snapshotStarted.await(5, TimeUnit.SECONDS));
            awaitThreadBlocked(snapshotThread.get());
            Assertions.assertEquals(1, snapshotDone.getCount());
            releaseAssignment.countDown();

            Assertions.assertSame(context.failure, runFailure.get(5, TimeUnit.SECONDS));
            Assertions.assertTrue(context.completedReaders.isEmpty());

            ElasticsearchSourceState snapshot = snapshotFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    Collections.singletonMap(0, Collections.singletonList("s0")),
                    toSplitIdMap(snapshot.getPendingSplit()));
            Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void shouldKeepReturnedSplitsOnceAcrossFailedAndDeferredReaderRegistration()
            throws Exception {
        TestingContext context = new TestingContext(2);
        context.readers.remove(1);
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, null, Collections.emptyList());

        List<ElasticsearchSourceSplit> unregisteredSplits = buildSplits(2);
        enumerator.addSplitsBack(unregisteredSplits, 1);
        Assertions.assertTrue(context.assignments.isEmpty());
        Assertions.assertEquals(2, enumerator.currentUnassignedSplitSize());

        context.failingReader = 0;
        List<ElasticsearchSourceSplit> failingSplits = buildSplits(2);
        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.addSplitsBack(failingSplits, 0)));
        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.registerReader(0)));
        Assertions.assertEquals(4, enumerator.currentUnassignedSplitSize());
        Assertions.assertTrue(context.completedReaders.isEmpty());

        context.failingReader = -1;
        context.readers.add(1);
        enumerator.registerReader(0);
        enumerator.registerReader(1);
        enumerator.run();

        Assertions.assertEquals(2, context.getAssignedSplitCount(0));
        Assertions.assertEquals(2, context.getAssignedSplitCount(1));
        Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList(0, 1)), new HashSet<>(context.completedReaders));
    }

    @Test
    public void addSplitsBackShouldDeduplicateRepeatedCallbacks() throws Exception {
        TestingContext context = new TestingContext(1);
        context.failingReader = 0;
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, null, Collections.emptyList());

        List<ElasticsearchSourceSplit> batch =
                Collections.singletonList(new ElasticsearchSourceSplit("s0", null));
        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.addSplitsBack(batch, 0)));
        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.addSplitsBack(batch, 0)));

        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
        Assertions.assertEquals(
                Collections.singletonMap(0, Collections.singletonList("s0")),
                toSplitIdMap(enumerator.snapshotState(1L).getPendingSplit()));

        context.failingReader = -1;
        enumerator.registerReader(0);
        enumerator.run();
        Assertions.assertEquals(
                Collections.singletonList("s0"), toSplitIds(context.getAssignedSplits(0)));
        Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
    }

    @Test
    public void restoreAfterPartialReaderFailureShouldAccountForEverySplitOnce() throws Exception {
        TestingContext initialContext = new TestingContext(2);
        initialContext.failingReader = 1;
        ElasticsearchSourceReader reader0 = new ElasticsearchSourceReader(null, null);
        initialContext.attachReader(0, reader0);

        Map<Integer, List<ElasticsearchSourceSplit>> pending = new HashMap<>();
        pending.put(0, Collections.singletonList(new ElasticsearchSourceSplit("s0", null)));
        pending.put(1, Collections.singletonList(new ElasticsearchSourceSplit("s1", null)));
        ElasticsearchSourceState initialState = new ElasticsearchSourceState(false, pending);

        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(
                        initialContext, initialState, null, Collections.emptyList());

        Assertions.assertSame(
                initialContext.failure,
                Assertions.assertThrows(RuntimeException.class, enumerator::run));
        Assertions.assertTrue(initialContext.completedReaders.isEmpty());

        ElasticsearchSourceState enumCheckpoint = enumerator.snapshotState(1L);
        List<ElasticsearchSourceSplit> reader0Checkpoint = reader0.snapshotState(1L);
        Assertions.assertEquals(
                Collections.singletonMap(1, Collections.singletonList("s1")),
                toSplitIdMap(enumCheckpoint.getPendingSplit()));
        Assertions.assertEquals(Collections.singletonList("s0"), toSplitIds(reader0Checkpoint));

        DefaultSerializer<ElasticsearchSourceState> enumSerializer = new DefaultSerializer<>();
        ElasticsearchSourceState restoredEnumState =
                enumSerializer.deserialize(enumSerializer.serialize(enumCheckpoint));
        DefaultSerializer<ArrayList<ElasticsearchSourceSplit>> splitListSerializer =
                new DefaultSerializer<>();
        List<ElasticsearchSourceSplit> restoredReader0Splits =
                splitListSerializer.deserialize(
                        splitListSerializer.serialize(new ArrayList<>(reader0Checkpoint)));

        // Discard initial context/enumerator/reader and verify recovery strictly from restored
        // checkpoint state with reader splits returned before reader registration.
        TestingContext restoredContext = new TestingContext(2);
        restoredContext.readers.clear();
        ElasticsearchSourceReader restoredReader0 = new ElasticsearchSourceReader(null, null);
        ElasticsearchSourceReader restoredReader1 = new ElasticsearchSourceReader(null, null);
        restoredContext.attachReader(0, restoredReader0);
        restoredContext.attachReader(1, restoredReader1);

        ElasticsearchSourceSplitEnumerator restoredEnumerator =
                new ElasticsearchSourceSplitEnumerator(
                        restoredContext, restoredEnumState, null, Collections.emptyList());

        restoredEnumerator.addSplitsBack(restoredReader0Splits, 0);
        Assertions.assertEquals(2, restoredEnumerator.currentUnassignedSplitSize());

        restoredContext.readers.add(0);
        restoredEnumerator.registerReader(0);
        restoredContext.readers.add(1);
        restoredEnumerator.registerReader(1);
        restoredEnumerator.run();

        List<String> restoredDelivered = new ArrayList<>();
        restoredDelivered.addAll(toSplitIds(restoredContext.getAssignedSplits(0)));
        restoredDelivered.addAll(toSplitIds(restoredContext.getAssignedSplits(1)));

        Assertions.assertEquals(Arrays.asList("s0", "s1"), restoredDelivered);
        Assertions.assertEquals(
                Collections.singletonList("s0"), toSplitIds(restoredReader0.snapshotState(2L)));
        Assertions.assertEquals(
                Collections.singletonList("s1"), toSplitIds(restoredReader1.snapshotState(2L)));
        Assertions.assertTrue(restoredEnumerator.snapshotState(2L).getPendingSplit().isEmpty());
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList(0, 1)),
                new HashSet<>(restoredContext.completedReaders));
    }

    @Test
    public void restoreShouldNotDuplicateSplitDeliveredBetweenEnumeratorAndReaderSnapshots()
            throws Exception {
        TestingContext initialContext = new TestingContext(1);
        ElasticsearchSourceReader initialReader0 = new ElasticsearchSourceReader(null, null);
        initialContext.attachReader(0, initialReader0);

        CountDownLatch discoveryStarted = new CountDownLatch(1);
        CountDownLatch releaseDiscovery = new CountDownLatch(1);
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(
                        initialContext, null, Collections.emptyList()) {
                    @Override
                    List<ElasticsearchSourceSplit> getElasticsearchSplit() {
                        discoveryStarted.countDown();
                        try {
                            if (!releaseDiscovery.await(5, TimeUnit.SECONDS)) {
                                throw new AssertionError("Timed out waiting to release discovery");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                        return Arrays.asList(
                                new ElasticsearchSourceSplit("s0", null),
                                new ElasticsearchSourceSplit("s1", null));
                    }
                };

        ExecutorService executor = Executors.newSingleThreadExecutor();
        ElasticsearchSourceState enumCheckpoint;
        List<ElasticsearchSourceSplit> readerCheckpoint;
        try {
            Future<?> runFuture = executor.submit(enumerator::run);
            Assertions.assertTrue(discoveryStarted.await(5, TimeUnit.SECONDS));

            // Enumerator takes checkpoint while discovery is still in-flight
            // (shouldEnumerate=true).
            enumCheckpoint = enumerator.snapshotState(1L);
            Assertions.assertTrue(enumCheckpoint.isShouldEnumerate());
            Assertions.assertTrue(enumCheckpoint.getPendingSplit().isEmpty());

            // Discovery completes and assigns s0/s1 before the reader takes checkpoint 1.
            releaseDiscovery.countDown();
            runFuture.get(5, TimeUnit.SECONDS);
            readerCheckpoint = initialReader0.snapshotState(1L);
        } finally {
            executor.shutdownNow();
        }

        DefaultSerializer<ElasticsearchSourceState> enumSerializer = new DefaultSerializer<>();
        ElasticsearchSourceState restoredEnumState =
                enumSerializer.deserialize(enumSerializer.serialize(enumCheckpoint));
        DefaultSerializer<ArrayList<ElasticsearchSourceSplit>> splitListSerializer =
                new DefaultSerializer<>();
        List<ElasticsearchSourceSplit> restoredReaderSplits =
                splitListSerializer.deserialize(
                        splitListSerializer.serialize(new ArrayList<>(readerCheckpoint)));

        TestingContext restoredContext = new TestingContext(1);
        restoredContext.readers.clear();
        ElasticsearchSourceSplitEnumerator restoredEnumerator =
                new ElasticsearchSourceSplitEnumerator(
                        restoredContext, restoredEnumState, null, Collections.emptyList()) {
                    @Override
                    List<ElasticsearchSourceSplit> getElasticsearchSplit() {
                        return Arrays.asList(
                                new ElasticsearchSourceSplit("s0", null),
                                new ElasticsearchSourceSplit("s1", null));
                    }
                };

        restoredEnumerator.addSplitsBack(restoredReaderSplits, 0);
        restoredContext.readers.add(0);
        restoredEnumerator.registerReader(0);
        restoredEnumerator.run();

        Assertions.assertEquals(
                Arrays.asList("s0", "s1"), toSplitIds(restoredContext.getAssignedSplits(0)));
        Assertions.assertTrue(restoredEnumerator.snapshotState(2L).getPendingSplit().isEmpty());
    }

    private static void awaitThreadBlocked(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.getState() != Thread.State.BLOCKED) {
            if (System.nanoTime() >= deadline) {
                Assertions.fail(
                        "Expected snapshot thread to block on stateLock, but state was "
                                + thread.getState());
            }
            Thread.sleep(10);
        }
    }

    @Test
    public void snapshotShouldStayImmutableAcrossLaterMutationsAndDelayedSerialization()
            throws Exception {
        TestingContext context = new TestingContext(2);
        context.readers.remove(0);
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, null, Collections.emptyList());

        Method addPendingSplit =
                ElasticsearchSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", java.util.Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, buildSplits(2));

        ElasticsearchSourceState snapshot = enumerator.snapshotState(1L);
        Map<Integer, List<String>> expectedSnapshotIds = toSplitIdMap(snapshot.getPendingSplit());

        Assertions.assertThrows(
                UnsupportedOperationException.class, () -> snapshot.getPendingSplit().clear());
        Assertions.assertThrows(
                UnsupportedOperationException.class,
                () ->
                        snapshot.getPendingSplit()
                                .get(0)
                                .add(new ElasticsearchSourceSplit("x", null)));

        enumerator.addSplitsBack(
                Collections.singletonList(new ElasticsearchSourceSplit("extra", null)), 0);
        enumerator.registerReader(1);

        Assertions.assertEquals(expectedSnapshotIds, toSplitIdMap(snapshot.getPendingSplit()));

        DefaultSerializer<ElasticsearchSourceState> serializer = new DefaultSerializer<>();
        ElasticsearchSourceState deserialized =
                serializer.deserialize(serializer.serialize(snapshot));
        Assertions.assertEquals(expectedSnapshotIds, toSplitIdMap(deserialized.getPendingSplit()));
    }

    private static List<String> toSplitIds(List<ElasticsearchSourceSplit> splits) {
        return splits.stream().map(ElasticsearchSourceSplit::splitId).collect(Collectors.toList());
    }

    private static Map<Integer, List<String>> toSplitIdMap(
            Map<Integer, List<ElasticsearchSourceSplit>> pendingSplit) {
        Map<Integer, List<String>> result = new HashMap<>();
        pendingSplit.forEach((reader, splits) -> result.put(reader, toSplitIds(splits)));
        return result;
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
        private final Map<Integer, ElasticsearchSourceReader> attachedReaders = new HashMap<>();
        private final List<Integer> completedReaders = new ArrayList<>();
        private final RuntimeException failure = new RuntimeException("split assignment failed");
        private int failingReader = -1;
        private CountDownLatch assignmentEntered;
        private CountDownLatch releaseAssignment;

        private TestingContext(int parallelism) {
            this.parallelism = parallelism;
            this.readers = new LinkedHashSet<>();
            for (int i = 0; i < parallelism; i++) {
                readers.add(i);
            }
        }

        private void setAssignLatch(
                CountDownLatch assignmentEntered, CountDownLatch releaseAssignment) {
            this.assignmentEntered = assignmentEntered;
            this.releaseAssignment = releaseAssignment;
        }

        private void attachReader(int subtaskId, ElasticsearchSourceReader reader) {
            attachedReaders.put(subtaskId, reader);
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
            if (assignmentEntered != null && releaseAssignment != null && !splits.isEmpty()) {
                assignmentEntered.countDown();
                try {
                    if (!releaseAssignment.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting for assignSplit release");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            if (subtaskId == failingReader && !splits.isEmpty()) {
                throw failure;
            }
            assignments.computeIfAbsent(subtaskId, ignored -> new ArrayList<>()).addAll(splits);
            ElasticsearchSourceReader reader = attachedReaders.get(subtaskId);
            if (reader != null) {
                reader.addSplits(splits);
            }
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

        private List<ElasticsearchSourceSplit> getAssignedSplits(int subtaskId) {
            return assignments.getOrDefault(subtaskId, Collections.emptyList());
        }

        private int getAssignedSplitCount(int subtaskId) {
            return assignments.getOrDefault(subtaskId, Collections.emptyList()).size();
        }
    }
}
