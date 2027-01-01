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

package org.apache.seatunnel.connectors.seatunnel.easysearch.source;

import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.easysearch.client.EasysearchClient;
import org.apache.seatunnel.connectors.seatunnel.easysearch.dto.source.IndexDocsCount;
import org.apache.seatunnel.connectors.seatunnel.easysearch.dto.source.ScrollResult;
import org.apache.seatunnel.connectors.seatunnel.easysearch.dto.source.SourceIndexInfo;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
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

class EasysearchSourceSplitEnumeratorTest {

    @Test
    void runShouldDeliverSplitBeforeSignalingCompletion() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        try (EasysearchSourceSplitEnumerator enumerator = openEnumerator(context, "a")) {
            enumerator.run();

            Assertions.assertEquals(1, context.getAssignedSplits(0).size());
            Assertions.assertEquals(Collections.singletonList(0), context.finishedReaders);
            Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplit().isEmpty());
        }
    }

    @Test
    void runShouldPropagateFailureAndRetryPendingSplitBeforeCompletion() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        context.failingReader = 0;
        try (EasysearchSourceSplitEnumerator enumerator = openEnumerator(context, "a")) {
            Assertions.assertSame(
                    context.failure,
                    Assertions.assertThrows(IllegalStateException.class, enumerator::run));
            Assertions.assertTrue(context.finishedReaders.isEmpty());
            Assertions.assertTrue(context.getAssignedSplits(0).isEmpty());
            List<EasysearchSourceSplit> pending =
                    enumerator.snapshotState(1L).getPendingSplit().get(0);
            Assertions.assertEquals(1, pending.size());
            Assertions.assertEquals("a", pending.get(0).getSourceIndexInfo().getIndex());

            enumerator.run();

            Assertions.assertEquals(pending, context.getAssignedSplits(0));
            Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
            Assertions.assertEquals(Collections.singletonList(0), context.finishedReaders);
        }
    }

    @Test
    void restoreShouldDeliverOnlyTheFailedReadersBatch() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new LinkedHashSet<>(Arrays.asList(0, 1)));
        context.failingReader = 1;
        try (EasysearchSourceSplitEnumerator enumerator = openEnumerator(context, "a", "b")) {
            Assertions.assertSame(
                    context.failure,
                    Assertions.assertThrows(IllegalStateException.class, enumerator::run));
            Assertions.assertTrue(context.finishedReaders.isEmpty());
            Assertions.assertEquals(1, context.getAssignedSplits(0).size());
            Assertions.assertEquals(
                    "a", context.getAssignedSplits(0).get(0).getSourceIndexInfo().getIndex());
            Assertions.assertTrue(context.getAssignedSplits(1).isEmpty());
            EasysearchSourceState checkpoint = enumerator.snapshotState(1L);
            Assertions.assertEquals(
                    Collections.singleton(1), checkpoint.getPendingSplit().keySet());
            List<EasysearchSourceSplit> pending = checkpoint.getPendingSplit().get(1);
            Assertions.assertEquals(1, pending.size());
            Assertions.assertEquals("b", pending.get(0).getSourceIndexInfo().getIndex());

            EasysearchSourceSplitEnumerator restored =
                    new EasysearchSourceSplitEnumerator(
                            context, checkpoint, null, Collections.emptyList());
            restored.run();

            Assertions.assertEquals(1, context.getAssignedSplits(0).size());
            Assertions.assertEquals(pending, context.getAssignedSplits(1));
            Assertions.assertTrue(restored.snapshotState(2L).getPendingSplit().isEmpty());
            Assertions.assertEquals(Arrays.asList(0, 1), context.finishedReaders);
        }
    }

    @Test
    void returnedSplitsShouldSurviveFailedReassignmentAndRegistration() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(context, null, Collections.emptyList());
        List<EasysearchSourceSplit> returned = Arrays.asList(newSplit("a"), newSplit("b"));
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
        Assertions.assertEquals(returned, enumerator.snapshotState(1L).getPendingSplit().get(0));
        Assertions.assertTrue(context.finishedReaders.isEmpty());

        enumerator.registerReader(0);

        Assertions.assertEquals(returned, context.getAssignedSplits(0));
        Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
    }

    private static EasysearchSourceSplitEnumerator openEnumerator(
            TestingEnumeratorContext context, String... indices) {
        return openEnumerator(context, null, indices);
    }

    private static EasysearchSourceSplitEnumerator openEnumerator(
            TestingEnumeratorContext context,
            EasysearchSourceState sourceState,
            String... indices) {
        ReadonlyConfig config = ReadonlyConfig.fromMap(Collections.singletonMap("index", "*"));
        EasysearchClient client = Mockito.mock(EasysearchClient.class);
        List<IndexDocsCount> counts = new ArrayList<>();
        for (String index : indices) {
            IndexDocsCount count = new IndexDocsCount();
            count.setIndex(index);
            count.setDocsCount(1L);
            counts.add(count);
        }
        Mockito.when(client.getIndexDocsCount("*")).thenReturn(counts);
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context, sourceState, config, Collections.singletonList("field"));
        try (MockedStatic<EasysearchClient> factory = Mockito.mockStatic(EasysearchClient.class)) {
            factory.when(() -> EasysearchClient.createInstance(config)).thenReturn(client);
            enumerator.open();
        }
        return enumerator;
    }

    @Test
    void addPendingSplitShouldAssignSplitsRoundRobin() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new HashSet<>(Arrays.asList(0, 1)));
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context, null, null, Collections.singletonList("field"));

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
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context, null, null, Collections.singletonList("field"));

        enumerator.addSplitsBack(
                Arrays.asList(newSplit("a"), newSplit("c"), newSplit("e"), newSplit("g")), 0);

        Assertions.assertEquals(4, context.getAssignedSplits(0).size());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void snapshotStateShouldKeepAssignCountAcrossRestore() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new HashSet<>(Arrays.asList(0, 1)));
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context, null, null, Collections.singletonList("field"));

        invokeAddPendingSplit(
                enumerator, Arrays.asList(newSplit("a"), newSplit("b"), newSplit("c")));
        EasysearchSourceState snapshot = enumerator.snapshotState(1L);

        Assertions.assertEquals(3, snapshot.getAssignCount());

        EasysearchSourceSplitEnumerator restored =
                new EasysearchSourceSplitEnumerator(
                        context, snapshot, null, Collections.singletonList("field"));
        invokeAddPendingSplit(restored, Collections.singletonList(newSplit("d")));
        EasysearchSourceState restoredSnapshot = restored.snapshotState(2L);

        Assertions.assertEquals(4, restoredSnapshot.getAssignCount());
    }

    @Test
    void concurrentSnapshotWaitsForSuccessfulAssignSplitAndSeesEmptyPendingState()
            throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        CountDownLatch assignmentEntered = new CountDownLatch(1);
        CountDownLatch releaseAssignment = new CountDownLatch(1);
        context.setAssignLatch(assignmentEntered, releaseAssignment);

        EasysearchSourceState initialState =
                new EasysearchSourceState(
                        false,
                        Collections.singletonMap(0, Collections.singletonList(newSplit("s0"))),
                        1);
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context, initialState, null, Collections.singletonList("field"));

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> assignFuture = executor.submit(enumerator::run);
            Assertions.assertTrue(assignmentEntered.await(5, TimeUnit.SECONDS));

            CountDownLatch snapshotStarted = new CountDownLatch(1);
            CountDownLatch snapshotDone = new CountDownLatch(1);
            AtomicReference<Thread> snapshotThread = new AtomicReference<>();
            Future<EasysearchSourceState> snapshotFuture =
                    executor.submit(
                            () -> {
                                snapshotThread.set(Thread.currentThread());
                                snapshotStarted.countDown();
                                EasysearchSourceState state = enumerator.snapshotState(1L);
                                snapshotDone.countDown();
                                return state;
                            });

            Assertions.assertTrue(snapshotStarted.await(5, TimeUnit.SECONDS));
            awaitThreadBlocked(snapshotThread.get());
            Assertions.assertEquals(1, snapshotDone.getCount());
            releaseAssignment.countDown();
            assignFuture.get(5, TimeUnit.SECONDS);

            EasysearchSourceState snapshot = snapshotFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(snapshot.getPendingSplit().isEmpty());
            Assertions.assertEquals(
                    Collections.singletonList("s0"), toSplitIds(context.getAssignedSplits(0)));
            Assertions.assertEquals(Collections.singletonList(0), context.getCompletedReaders());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void runShouldHoldStateLockAcrossPublishingPendingSplitsAndAssignSplit() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        CountDownLatch assignmentEntered = new CountDownLatch(1);
        CountDownLatch releaseAssignment = new CountDownLatch(1);
        context.setAssignLatch(assignmentEntered, releaseAssignment);

        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context, null, null, Collections.singletonList("field")) {
                    @Override
                    List<EasysearchSourceSplit> getEasysearchSplit() {
                        return Arrays.asList(newSplit("s0"), newSplit("s1"));
                    }
                };

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> runFuture = executor.submit(enumerator::run);
            Assertions.assertTrue(assignmentEntered.await(5, TimeUnit.SECONDS));

            CountDownLatch snapshotStarted = new CountDownLatch(1);
            CountDownLatch snapshotDone = new CountDownLatch(1);
            AtomicReference<Thread> snapshotThread = new AtomicReference<>();
            Future<EasysearchSourceState> snapshotFuture =
                    executor.submit(
                            () -> {
                                snapshotThread.set(Thread.currentThread());
                                snapshotStarted.countDown();
                                EasysearchSourceState state = enumerator.snapshotState(1L);
                                snapshotDone.countDown();
                                return state;
                            });

            Assertions.assertTrue(snapshotStarted.await(5, TimeUnit.SECONDS));
            awaitThreadBlocked(snapshotThread.get());
            Assertions.assertEquals(1, snapshotDone.getCount());

            releaseAssignment.countDown();
            runFuture.get(5, TimeUnit.SECONDS);

            EasysearchSourceState snapshot = snapshotFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertFalse(snapshot.isShouldEnumerate());
            Assertions.assertTrue(snapshot.getPendingSplit().isEmpty());
            Assertions.assertEquals(
                    Arrays.asList("s0", "s1"), toSplitIds(context.getAssignedSplits(0)));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void concurrentSnapshotPreservesPendingBatchAndPropagatesErrorOnFailure() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        CountDownLatch assignmentEntered = new CountDownLatch(1);
        CountDownLatch releaseAssignment = new CountDownLatch(1);
        context.setAssignLatch(assignmentEntered, releaseAssignment);
        context.setFailingReader(0);

        EasysearchSourceState initialState =
                new EasysearchSourceState(
                        false,
                        Collections.singletonMap(0, Collections.singletonList(newSplit("s0"))),
                        1);
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context, initialState, null, Collections.singletonList("field"));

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
            Future<EasysearchSourceState> snapshotFuture =
                    executor.submit(
                            () -> {
                                snapshotThread.set(Thread.currentThread());
                                snapshotStarted.countDown();
                                EasysearchSourceState state = enumerator.snapshotState(1L);
                                snapshotDone.countDown();
                                return state;
                            });

            Assertions.assertTrue(snapshotStarted.await(5, TimeUnit.SECONDS));
            awaitThreadBlocked(snapshotThread.get());
            Assertions.assertEquals(1, snapshotDone.getCount());
            releaseAssignment.countDown();

            Assertions.assertSame(context.getFailure(), runFailure.get(5, TimeUnit.SECONDS));
            Assertions.assertTrue(context.getCompletedReaders().isEmpty());

            EasysearchSourceState snapshot = snapshotFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    Collections.singletonMap(0, Collections.singletonList("s0")),
                    toSplitIdMap(snapshot.getPendingSplit()));
            Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void propagateErrorsAcrossRegisterReaderAndAddSplitsBackWithoutDuplicatingPending()
            throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        context.setFailingReader(0);
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context,
                        new EasysearchSourceState(false, Collections.emptyMap(), 0),
                        null,
                        Collections.singletonList("field"));

        List<EasysearchSourceSplit> returnedSplits = Arrays.asList(newSplit("a"), newSplit("b"));
        Assertions.assertSame(
                context.getFailure(),
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.addSplitsBack(returnedSplits, 0)));
        Assertions.assertEquals(
                Collections.singletonMap(0, Arrays.asList("a", "b")),
                toSplitIdMap(enumerator.snapshotState(1L).getPendingSplit()));

        Assertions.assertSame(
                context.getFailure(),
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.registerReader(0)));
        Assertions.assertEquals(
                Collections.singletonMap(0, Arrays.asList("a", "b")),
                toSplitIdMap(enumerator.snapshotState(2L).getPendingSplit()));
        Assertions.assertTrue(context.getCompletedReaders().isEmpty());

        context.setFailingReader(-1);
        enumerator.registerReader(0);
        enumerator.run();
        Assertions.assertEquals(Arrays.asList("a", "b"), toSplitIds(context.getAssignedSplits(0)));
        Assertions.assertTrue(enumerator.snapshotState(3L).getPendingSplit().isEmpty());
        Assertions.assertEquals(Collections.singletonList(0), context.getCompletedReaders());
    }

    @Test
    void addSplitsBackShouldDeduplicateRepeatedCallbacks() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        context.setFailingReader(0);
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context,
                        new EasysearchSourceState(false, Collections.emptyMap(), 0),
                        null,
                        Collections.singletonList("field"));

        List<EasysearchSourceSplit> batch = Collections.singletonList(newSplit("s0"));
        Assertions.assertSame(
                context.getFailure(),
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.addSplitsBack(batch, 0)));
        Assertions.assertSame(
                context.getFailure(),
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.addSplitsBack(batch, 0)));

        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
        Assertions.assertEquals(
                Collections.singletonMap(0, Collections.singletonList("s0")),
                toSplitIdMap(enumerator.snapshotState(1L).getPendingSplit()));

        context.setFailingReader(-1);
        enumerator.registerReader(0);
        enumerator.run();
        Assertions.assertEquals(
                Collections.singletonList("s0"), toSplitIds(context.getAssignedSplits(0)));
        Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
    }

    @Test
    void restoreAfterPartialReaderFailureShouldAccountForEverySplitOnce() throws Exception {
        TestingEnumeratorContext initialContext =
                new TestingEnumeratorContext(2, new HashSet<>(Arrays.asList(0, 1)));
        initialContext.setFailingReader(1);
        EasysearchSourceReader reader0 = newReader();
        initialContext.attachReader(0, reader0);

        Map<Integer, List<EasysearchSourceSplit>> pending = new HashMap<>();
        pending.put(0, Collections.singletonList(newSplit("s0")));
        pending.put(1, Collections.singletonList(newSplit("s1")));
        EasysearchSourceState initialState = new EasysearchSourceState(false, pending, 2);

        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        initialContext, initialState, null, Collections.singletonList("field"));

        Assertions.assertSame(
                initialContext.getFailure(),
                Assertions.assertThrows(RuntimeException.class, enumerator::run));
        Assertions.assertTrue(initialContext.getCompletedReaders().isEmpty());

        EasysearchSourceState enumCheckpoint = enumerator.snapshotState(1L);
        List<EasysearchSourceSplit> reader0Checkpoint = reader0.snapshotState(1L);
        Assertions.assertEquals(
                Collections.singletonMap(1, Collections.singletonList("s1")),
                toSplitIdMap(enumCheckpoint.getPendingSplit()));
        Assertions.assertEquals(Collections.singletonList("s0"), toSplitIds(reader0Checkpoint));

        DefaultSerializer<EasysearchSourceState> enumSerializer = new DefaultSerializer<>();
        EasysearchSourceState restoredEnumState =
                enumSerializer.deserialize(enumSerializer.serialize(enumCheckpoint));
        DefaultSerializer<ArrayList<EasysearchSourceSplit>> splitListSerializer =
                new DefaultSerializer<>();
        List<EasysearchSourceSplit> restoredReader0Splits =
                splitListSerializer.deserialize(
                        splitListSerializer.serialize(new ArrayList<>(reader0Checkpoint)));

        // Discard initial context/enumerator/reader and verify recovery strictly from restored
        // checkpoint state with reader splits returned before reader registration.
        TestingEnumeratorContext restoredContext = new TestingEnumeratorContext(2, new HashSet<>());
        EasysearchSourceReader restoredReader0 = newReader();
        EasysearchSourceReader restoredReader1 = newReader();
        restoredContext.attachReader(0, restoredReader0);
        restoredContext.attachReader(1, restoredReader1);

        EasysearchSourceSplitEnumerator restoredEnumerator =
                new EasysearchSourceSplitEnumerator(
                        restoredContext,
                        restoredEnumState,
                        null,
                        Collections.singletonList("field"));

        restoredEnumerator.addSplitsBack(restoredReader0Splits, 0);
        Assertions.assertEquals(2, restoredEnumerator.currentUnassignedSplitSize());

        restoredContext.registeredReaders().add(0);
        restoredEnumerator.registerReader(0);
        restoredContext.registeredReaders().add(1);
        restoredEnumerator.registerReader(1);
        restoredEnumerator.run();

        List<String> restoredDelivered = new ArrayList<>();
        restoredDelivered.addAll(toSplitIds(restoredContext.getAssignedSplits(0)));
        restoredDelivered.addAll(toSplitIds(restoredContext.getAssignedSplits(1)));

        Assertions.assertEquals(Arrays.asList("s0", "s1"), restoredDelivered);
        Assertions.assertEquals(
                Collections.singletonList("s0"), toSplitIds(restoredContext.getAssignedSplits(0)));
        Assertions.assertEquals(
                Collections.singletonList("s1"), toSplitIds(restoredContext.getAssignedSplits(1)));
        Assertions.assertEquals(
                Collections.singletonList("s0"), toSplitIds(restoredReader0.snapshotState(2L)));
        Assertions.assertEquals(
                Collections.singletonList("s1"), toSplitIds(restoredReader1.snapshotState(2L)));
        Assertions.assertTrue(restoredEnumerator.snapshotState(2L).getPendingSplit().isEmpty());
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList(0, 1)),
                new HashSet<>(restoredContext.getCompletedReaders()));
    }

    @Test
    void restoreShouldNotDuplicateSplitDeliveredBetweenEnumeratorAndReaderSnapshots()
            throws Exception {
        TestingEnumeratorContext initialContext =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        EasysearchSourceReader initialReader0 = newReader();
        initialContext.attachReader(0, initialReader0);

        CountDownLatch discoveryStarted = new CountDownLatch(1);
        CountDownLatch releaseDiscovery = new CountDownLatch(1);
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        initialContext, null, null, Collections.singletonList("field")) {
                    @Override
                    List<EasysearchSourceSplit> getEasysearchSplit() {
                        discoveryStarted.countDown();
                        try {
                            if (!releaseDiscovery.await(5, TimeUnit.SECONDS)) {
                                throw new AssertionError("Timed out waiting to release discovery");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                        return Arrays.asList(newSplit("s0"), newSplit("s1"));
                    }
                };

        ExecutorService executor = Executors.newSingleThreadExecutor();
        EasysearchSourceState enumCheckpoint;
        List<EasysearchSourceSplit> readerCheckpoint;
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

        DefaultSerializer<EasysearchSourceState> enumSerializer = new DefaultSerializer<>();
        EasysearchSourceState restoredEnumState =
                enumSerializer.deserialize(enumSerializer.serialize(enumCheckpoint));
        DefaultSerializer<ArrayList<EasysearchSourceSplit>> splitListSerializer =
                new DefaultSerializer<>();
        List<EasysearchSourceSplit> restoredReaderSplits =
                splitListSerializer.deserialize(
                        splitListSerializer.serialize(new ArrayList<>(readerCheckpoint)));

        TestingEnumeratorContext restoredContext1 =
                new TestingEnumeratorContext(1, new HashSet<>());
        EasysearchSourceReader restoredReader1 = newReader();
        EasysearchClient mockReaderClient = Mockito.mock(EasysearchClient.class);
        ScrollResult emptyScroll = new ScrollResult();
        emptyScroll.setDocs(Collections.emptyList());
        Mockito.when(
                        mockReaderClient.searchByScroll(
                                Mockito.anyString(),
                                Mockito.anyList(),
                                Mockito.anyMap(),
                                Mockito.anyString(),
                                Mockito.anyInt()))
                .thenReturn(emptyScroll);
        injectClient(restoredReader1, mockReaderClient);
        restoredContext1.attachReader(0, restoredReader1);

        CountDownLatch rediscoveryStarted = new CountDownLatch(1);
        CountDownLatch releaseRediscovery = new CountDownLatch(1);
        EasysearchSourceSplitEnumerator restoredEnumerator1 =
                new EasysearchSourceSplitEnumerator(
                        restoredContext1,
                        restoredEnumState,
                        null,
                        Collections.singletonList("field")) {
                    @Override
                    List<EasysearchSourceSplit> getEasysearchSplit() {
                        rediscoveryStarted.countDown();
                        try {
                            if (!releaseRediscovery.await(5, TimeUnit.SECONDS)) {
                                throw new AssertionError(
                                        "Timed out waiting to release rediscovery");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                        return Arrays.asList(newSplit("s0"), newSplit("s1"));
                    }
                };

        restoredEnumerator1.addSplitsBack(restoredReaderSplits, 0);
        restoredContext1.registeredReaders().add(0);
        restoredEnumerator1.registerReader(0);

        Assertions.assertEquals(
                Arrays.asList("s0", "s1"), toSplitIds(restoredContext1.getAssignedSplits(0)));
        Assertions.assertTrue(restoredEnumerator1.snapshotState(2L).getPendingSplit().isEmpty());

        ExecutorService restoreExecutor = Executors.newSingleThreadExecutor();
        EasysearchSourceState enumCheckpoint2;
        List<EasysearchSourceSplit> readerCheckpoint2;
        try {
            Future<?> restoreRunFuture = restoreExecutor.submit(restoredEnumerator1::run);
            Assertions.assertTrue(rediscoveryStarted.await(5, TimeUnit.SECONDS));

            // Reader completes s0 while rediscovery is still paused, leaving only s1 unread.
            @SuppressWarnings("unchecked")
            Collector<SeaTunnelRow> collector = Mockito.mock(Collector.class);
            Mockito.when(collector.getCheckpointLock()).thenReturn(new Object());
            restoredReader1.pollNext(collector);
            readerCheckpoint2 = restoredReader1.snapshotState(2L);
            Assertions.assertEquals(Collections.singletonList("s1"), toSplitIds(readerCheckpoint2));

            enumCheckpoint2 = restoredEnumerator1.snapshotState(2L);
            Assertions.assertTrue(enumCheckpoint2.isShouldEnumerate());
            Assertions.assertTrue(enumCheckpoint2.getPendingSplit().isEmpty());

            releaseRediscovery.countDown();
            restoreRunFuture.get(5, TimeUnit.SECONDS);
        } finally {
            restoreExecutor.shutdownNow();
        }

        // Second restore: discovery completes now; finished s0 must NOT be replayed.
        EasysearchSourceState restoredEnumState2 =
                enumSerializer.deserialize(enumSerializer.serialize(enumCheckpoint2));
        List<EasysearchSourceSplit> restoredReaderSplits2 =
                splitListSerializer.deserialize(
                        splitListSerializer.serialize(new ArrayList<>(readerCheckpoint2)));

        TestingEnumeratorContext restoredContext2 =
                new TestingEnumeratorContext(1, new HashSet<>());
        EasysearchSourceSplitEnumerator restoredEnumerator2 =
                new EasysearchSourceSplitEnumerator(
                        restoredContext2,
                        restoredEnumState2,
                        null,
                        Collections.singletonList("field")) {
                    @Override
                    List<EasysearchSourceSplit> getEasysearchSplit() {
                        return Arrays.asList(newSplit("s0"), newSplit("s1"));
                    }
                };

        restoredEnumerator2.addSplitsBack(restoredReaderSplits2, 0);
        restoredContext2.registeredReaders().add(0);
        restoredEnumerator2.registerReader(0);
        restoredEnumerator2.run();

        Assertions.assertEquals(
                Collections.singletonList("s1"), toSplitIds(restoredContext2.getAssignedSplits(0)));
        Assertions.assertTrue(restoredEnumerator2.snapshotState(3L).getPendingSplit().isEmpty());
    }

    @Test
    void freshRunAndRestoreShouldPreserveIndicesWithCollidingSplitIdHashes() throws Exception {
        Assertions.assertEquals("logs-an".hashCode(), "logs-c0".hashCode());

        // Fresh run must deliver both indices even though splitId() (index.hashCode()) collides.
        TestingEnumeratorContext freshContext =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        try (EasysearchSourceSplitEnumerator freshEnumerator =
                openEnumerator(freshContext, "logs-an", "logs-c0")) {
            freshEnumerator.run();

            List<String> freshIndices =
                    freshContext.getAssignedSplits(0).stream()
                            .map(split -> split.getSourceIndexInfo().getIndex())
                            .collect(Collectors.toList());
            Assertions.assertEquals(Arrays.asList("logs-an", "logs-c0"), freshIndices);
            Assertions.assertTrue(freshEnumerator.snapshotState(1L).getPendingSplit().isEmpty());
        }

        // Restore with logs-an already in reader state: logs-c0 must still be discovered and
        // assigned.
        EasysearchSourceSplit logsAnSplit =
                new EasysearchSourceSplit(
                        String.valueOf("logs-an".hashCode()),
                        new SourceIndexInfo(
                                "logs-an",
                                Collections.emptyList(),
                                Collections.emptyMap(),
                                "1m",
                                10));
        TestingEnumeratorContext restoredContext = new TestingEnumeratorContext(1, new HashSet<>());
        EasysearchSourceState state = new EasysearchSourceState(true, Collections.emptyMap(), 0);
        try (EasysearchSourceSplitEnumerator restoredEnumerator =
                openEnumerator(restoredContext, state, "logs-an", "logs-c0")) {
            restoredEnumerator.addSplitsBack(Collections.singletonList(logsAnSplit), 0);
            restoredContext.registeredReaders().add(0);
            restoredEnumerator.registerReader(0);
            restoredEnumerator.run();

            List<String> restoredIndices =
                    restoredContext.getAssignedSplits(0).stream()
                            .map(split -> split.getSourceIndexInfo().getIndex())
                            .collect(Collectors.toList());
            Assertions.assertEquals(Arrays.asList("logs-an", "logs-c0"), restoredIndices);
            Assertions.assertTrue(restoredEnumerator.snapshotState(2L).getPendingSplit().isEmpty());
        }
    }

    @Test
    void restoreShouldHandleLegacyStateWithoutRestoredSplitKeys() throws Exception {
        EasysearchSourceState legacyState =
                new EasysearchSourceState(
                        false,
                        Collections.singletonMap(0, Collections.singletonList(newSplit("s0"))),
                        1);
        Field restoredSplitKeysField =
                EasysearchSourceState.class.getDeclaredField("restoredSplitKeys");
        restoredSplitKeysField.setAccessible(true);
        restoredSplitKeysField.set(legacyState, null);

        Assertions.assertTrue(legacyState.getRestoredSplitKeys().isEmpty());

        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context, legacyState, null, Collections.singletonList("field"));
        enumerator.run();

        Assertions.assertEquals(
                Collections.singletonList("s0"), toSplitIds(context.getAssignedSplits(0)));
        Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplit().isEmpty());
    }

    @Test
    void restoreShouldRemapOutOfRangePendingSplitsOnScaleDown() throws Exception {
        for (boolean shouldEnumerate : Arrays.asList(false, true)) {
            Map<Integer, List<EasysearchSourceSplit>> pending = new HashMap<>();
            pending.put(0, Collections.singletonList(newIndexSplit("idx-a")));
            pending.put(1, Collections.singletonList(newIndexSplit("idx-b")));
            EasysearchSourceState savedState =
                    new EasysearchSourceState(shouldEnumerate, pending, 2);

            DefaultSerializer<EasysearchSourceState> serializer = new DefaultSerializer<>();
            EasysearchSourceState restoredState =
                    serializer.deserialize(serializer.serialize(savedState));

            TestingEnumeratorContext scaledContext =
                    new TestingEnumeratorContext(1, new HashSet<>());
            try (EasysearchSourceSplitEnumerator enumerator =
                    openEnumerator(scaledContext, restoredState, "idx-a", "idx-b")) {
                scaledContext.registeredReaders().add(0);
                enumerator.registerReader(0);
                enumerator.run();

                List<String> deliveredIndices =
                        scaledContext.getAssignedSplits(0).stream()
                                .map(split -> split.getSourceIndexInfo().getIndex())
                                .collect(Collectors.toList());
                Assertions.assertEquals(Arrays.asList("idx-a", "idx-b"), deliveredIndices);
                Assertions.assertEquals(
                        Collections.singletonList(0), scaledContext.getCompletedReaders());
                Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplit().isEmpty());
            }
        }
    }

    @Test
    void restoreLegacyPendingWithShouldEnumerateTrueShouldNotDuplicateAfterRegistration()
            throws Exception {
        Map<Integer, List<EasysearchSourceSplit>> legacyPending = new HashMap<>();
        legacyPending.put(0, Collections.singletonList(newIndexSplit("idx-a")));
        legacyPending.put(1, Collections.singletonList(newIndexSplit("idx-b")));
        EasysearchSourceState legacyState = new EasysearchSourceState(true, legacyPending, 2);
        Field restoredSplitKeysField =
                EasysearchSourceState.class.getDeclaredField("restoredSplitKeys");
        restoredSplitKeysField.setAccessible(true);
        restoredSplitKeysField.set(legacyState, null);

        DefaultSerializer<EasysearchSourceState> serializer = new DefaultSerializer<>();
        EasysearchSourceState restoredState =
                serializer.deserialize(serializer.serialize(legacyState));
        Assertions.assertTrue(restoredState.getRestoredSplitKeys().isEmpty());

        TestingEnumeratorContext context = new TestingEnumeratorContext(2, new HashSet<>());
        try (EasysearchSourceSplitEnumerator enumerator =
                openEnumerator(context, restoredState, "idx-a", "idx-b")) {
            context.registeredReaders().add(0);
            enumerator.registerReader(0);
            context.registeredReaders().add(1);
            enumerator.registerReader(1);

            Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplit().isEmpty());

            enumerator.run();

            Assertions.assertEquals(
                    Collections.singletonList("idx-a"),
                    context.getAssignedSplits(0).stream()
                            .map(split -> split.getSourceIndexInfo().getIndex())
                            .collect(Collectors.toList()));
            Assertions.assertEquals(
                    Collections.singletonList("idx-b"),
                    context.getAssignedSplits(1).stream()
                            .map(split -> split.getSourceIndexInfo().getIndex())
                            .collect(Collectors.toList()));
            Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
        }
    }

    @Test
    void addSplitsBackShouldPreserveMultiplicityWithinBatchAndRemainIdempotentOnRetry()
            throws Exception {
        EasysearchSourceState state = new EasysearchSourceState(false, Collections.emptyMap(), 2);
        TestingEnumeratorContext context = new TestingEnumeratorContext(1, new HashSet<>());
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context, state, null, Collections.singletonList("field"));

        List<EasysearchSourceSplit> batch =
                Arrays.asList(newIndexSplit("idx-a"), newIndexSplit("idx-a"));
        enumerator.addSplitsBack(batch, 0);
        // Repeated retry before reader registration must remain idempotent.
        enumerator.addSplitsBack(batch, 0);

        Assertions.assertEquals(2, enumerator.currentUnassignedSplitSize());
        context.registeredReaders().add(0);
        enumerator.registerReader(0);
        enumerator.run();

        Assertions.assertEquals(2, context.getAssignedSplits(0).size());
        Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplit().isEmpty());
    }

    private static EasysearchSourceSplit newIndexSplit(String indexName) {
        return new EasysearchSourceSplit(
                String.valueOf(indexName.hashCode()),
                new SourceIndexInfo(
                        indexName, Collections.emptyList(), Collections.emptyMap(), "1m", 10));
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
    void snapshotShouldStayImmutableAcrossLaterMutationsAndDelayedSerialization() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, Collections.singleton(1));
        EasysearchSourceSplitEnumerator enumerator =
                new EasysearchSourceSplitEnumerator(
                        context, null, null, Collections.singletonList("field"));

        invokeAddPendingSplit(enumerator, Arrays.asList(newSplit("a"), newSplit("b")));
        EasysearchSourceState snapshot = enumerator.snapshotState(1L);
        Map<Integer, List<String>> expectedSnapshotIds = toSplitIdMap(snapshot.getPendingSplit());

        Assertions.assertThrows(
                UnsupportedOperationException.class, () -> snapshot.getPendingSplit().clear());
        Assertions.assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.getPendingSplit().get(0).add(newSplit("x")));

        enumerator.addSplitsBack(Collections.singletonList(newSplit("c")), 0);
        enumerator.registerReader(1);

        Assertions.assertEquals(expectedSnapshotIds, toSplitIdMap(snapshot.getPendingSplit()));

        DefaultSerializer<EasysearchSourceState> serializer = new DefaultSerializer<>();
        EasysearchSourceState deserialized = serializer.deserialize(serializer.serialize(snapshot));
        Assertions.assertEquals(expectedSnapshotIds, toSplitIdMap(deserialized.getPendingSplit()));
    }

    private static List<String> toSplitIds(List<EasysearchSourceSplit> splits) {
        return splits.stream().map(EasysearchSourceSplit::splitId).collect(Collectors.toList());
    }

    private static Map<Integer, List<String>> toSplitIdMap(
            Map<Integer, List<EasysearchSourceSplit>> pendingSplit) {
        Map<Integer, List<String>> result = new HashMap<>();
        pendingSplit.forEach((reader, splits) -> result.put(reader, toSplitIds(splits)));
        return result;
    }

    private static EasysearchSourceReader newReader() {
        return new EasysearchSourceReader(
                null, null, new SeaTunnelRowType(new String[0], new SeaTunnelDataType<?>[0]));
    }

    private static void injectClient(EasysearchSourceReader reader, EasysearchClient client)
            throws Exception {
        Field ezsClientField = EasysearchSourceReader.class.getDeclaredField("ezsClient");
        ezsClientField.setAccessible(true);
        ezsClientField.set(reader, client);
    }

    private static EasysearchSourceSplit newSplit(String splitId) {
        return new EasysearchSourceSplit(
                splitId,
                new SourceIndexInfo(
                        "index-" + splitId,
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        "1m",
                        10));
    }

    private static void invokeAddPendingSplit(
            EasysearchSourceSplitEnumerator enumerator, Collection<EasysearchSourceSplit> splits)
            throws Exception {
        Method addPendingSplit =
                EasysearchSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, splits);
    }

    private static class TestingEnumeratorContext
            implements SourceSplitEnumerator.Context<EasysearchSourceSplit> {
        private final int parallelism;
        private final Set<Integer> registeredReaders;
        private final Map<Integer, List<EasysearchSourceSplit>> assignedSplitsByReader =
                new HashMap<>();
        private final Map<Integer, EasysearchSourceReader> attachedReaders = new HashMap<>();
        private final List<Integer> finishedReaders = new ArrayList<>();
        private final IllegalStateException failure =
                new IllegalStateException("injected assignment failure");
        private int failingReader = -1;
        private boolean resetFailureAfterThrow = true;
        private CountDownLatch assignmentEntered;
        private CountDownLatch releaseAssignment;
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

        private void setAssignLatch(
                CountDownLatch assignmentEntered, CountDownLatch releaseAssignment) {
            this.assignmentEntered = assignmentEntered;
            this.releaseAssignment = releaseAssignment;
        }

        private void setFailingReader(int failingReader) {
            this.failingReader = failingReader;
            this.resetFailureAfterThrow = false;
        }

        private void attachReader(int subtaskId, EasysearchSourceReader reader) {
            attachedReaders.put(subtaskId, reader);
        }

        private RuntimeException getFailure() {
            return failure;
        }

        private List<Integer> getCompletedReaders() {
            return finishedReaders;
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
        public void assignSplit(int subtaskId, List<EasysearchSourceSplit> splits) {
            Assertions.assertFalse(
                    finishedReaders.contains(subtaskId), "Assignment after completion");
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
                if (resetFailureAfterThrow) {
                    failingReader = -1;
                }
                throw failure;
            }
            assignedSplitsByReader
                    .computeIfAbsent(subtaskId, ignored -> new ArrayList<>())
                    .addAll(splits);
            EasysearchSourceReader reader = attachedReaders.get(subtaskId);
            if (reader != null) {
                reader.addSplits(splits);
            }
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            finishedReaders.add(subtask);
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

        private List<EasysearchSourceSplit> getAssignedSplits(int subtaskId) {
            return assignedSplitsByReader.getOrDefault(subtaskId, Collections.emptyList());
        }
    }
}
