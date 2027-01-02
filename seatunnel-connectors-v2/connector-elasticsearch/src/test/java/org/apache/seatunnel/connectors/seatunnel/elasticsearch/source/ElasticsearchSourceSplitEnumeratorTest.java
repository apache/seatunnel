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
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.client.EsRestClient;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.config.ElasticsearchConfig;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.config.SearchApiTypeEnum;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.config.SearchTypeEnum;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.dto.source.IndexDocsCount;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.dto.source.ScrollResult;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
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
import java.util.function.Function;
import java.util.stream.Collectors;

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
                                new ElasticsearchSourceSplit("s0", createScrollConfig("idx-0")),
                                new ElasticsearchSourceSplit("s1", createScrollConfig("idx-1")));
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

        TestingContext restoredContext1 = new TestingContext(1);
        restoredContext1.readers.clear();
        ElasticsearchSourceReader restoredReader1 = new ElasticsearchSourceReader(null, null);
        EsRestClient mockReaderClient = Mockito.mock(EsRestClient.class);
        ScrollResult emptyScroll = new ScrollResult();
        emptyScroll.setDocs(Collections.emptyList());
        Mockito.when(
                        mockReaderClient.searchByScroll(
                                Mockito.anyString(),
                                Mockito.anyList(),
                                Mockito.anyMap(),
                                Mockito.anyString(),
                                Mockito.anyInt(),
                                Mockito.any(),
                                Mockito.anyInt(),
                                Mockito.anyInt()))
                .thenReturn(emptyScroll);
        injectEsRestClient(restoredReader1, mockReaderClient);
        restoredContext1.attachReader(0, restoredReader1);

        CountDownLatch rediscoveryStarted = new CountDownLatch(1);
        CountDownLatch releaseRediscovery = new CountDownLatch(1);
        ElasticsearchSourceSplitEnumerator restoredEnumerator1 =
                new ElasticsearchSourceSplitEnumerator(
                        restoredContext1, restoredEnumState, null, Collections.emptyList()) {
                    @Override
                    List<ElasticsearchSourceSplit> getElasticsearchSplit() {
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
                        return Arrays.asList(
                                new ElasticsearchSourceSplit("s0", createScrollConfig("idx-0")),
                                new ElasticsearchSourceSplit("s1", createScrollConfig("idx-1")));
                    }
                };

        restoredEnumerator1.addSplitsBack(restoredReaderSplits, 0);
        restoredContext1.readers.add(0);
        restoredEnumerator1.registerReader(0);

        Assertions.assertEquals(
                Arrays.asList("s0", "s1"), toSplitIds(restoredContext1.getAssignedSplits(0)));
        Assertions.assertTrue(restoredEnumerator1.snapshotState(2L).getPendingSplit().isEmpty());

        ExecutorService restoreExecutor = Executors.newSingleThreadExecutor();
        ElasticsearchSourceState enumCheckpoint2;
        List<ElasticsearchSourceSplit> readerCheckpoint2;
        try {
            Future<?> restoreRunFuture = restoreExecutor.submit(restoredEnumerator1::run);
            Assertions.assertTrue(rediscoveryStarted.await(5, TimeUnit.SECONDS));

            // Reader completes s0 while rediscovery is paused, leaving only s1 unread.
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
        ElasticsearchSourceState restoredEnumState2 =
                enumSerializer.deserialize(enumSerializer.serialize(enumCheckpoint2));
        List<ElasticsearchSourceSplit> restoredReaderSplits2 =
                splitListSerializer.deserialize(
                        splitListSerializer.serialize(new ArrayList<>(readerCheckpoint2)));

        TestingContext restoredContext2 = new TestingContext(1);
        restoredContext2.readers.clear();
        ElasticsearchSourceSplitEnumerator restoredEnumerator2 =
                new ElasticsearchSourceSplitEnumerator(
                        restoredContext2, restoredEnumState2, null, Collections.emptyList()) {
                    @Override
                    List<ElasticsearchSourceSplit> getElasticsearchSplit() {
                        return Arrays.asList(
                                new ElasticsearchSourceSplit("s0", createScrollConfig("idx-0")),
                                new ElasticsearchSourceSplit("s1", createScrollConfig("idx-1")));
                    }
                };

        restoredEnumerator2.addSplitsBack(restoredReaderSplits2, 0);
        restoredContext2.readers.add(0);
        restoredEnumerator2.registerReader(0);
        restoredEnumerator2.run();

        Assertions.assertEquals(
                Collections.singletonList("s1"), toSplitIds(restoredContext2.getAssignedSplits(0)));
        Assertions.assertTrue(restoredEnumerator2.snapshotState(3L).getPendingSplit().isEmpty());
    }

    @Test
    public void freshRunAndRestoreShouldPreserveOverlappingIndexListQueries() throws Exception {
        ElasticsearchConfig wildcardConfig = createScrollConfig("logs-*");
        wildcardConfig.setQuery(
                Collections.singletonMap(
                        "range",
                        Collections.singletonMap("c_int", Collections.singletonMap("lt", 10))));

        ElasticsearchConfig exactConfig = createScrollConfig("logs-2026");
        exactConfig.setQuery(
                Collections.singletonMap(
                        "range",
                        Collections.singletonMap("c_int", Collections.singletonMap("gte", 10))));

        List<ElasticsearchConfig> indexListConfigs = Arrays.asList(wildcardConfig, exactConfig);
        IndexDocsCount resolvedIndex = new IndexDocsCount();
        resolvedIndex.setIndex("logs-2026");
        resolvedIndex.setDocsCount(20L);

        EsRestClient client = Mockito.mock(EsRestClient.class);
        Mockito.when(client.getIndexDocsCount("logs-*"))
                .thenReturn(Collections.singletonList(resolvedIndex));
        Mockito.when(client.getIndexDocsCount("logs-2026"))
                .thenReturn(Collections.singletonList(resolvedIndex));

        // Fresh run must assign both logical index_list queries even though both resolve to
        // logs-2026.
        TestingContext freshContext = new TestingContext(1);
        try (ElasticsearchSourceSplitEnumerator freshEnumerator =
                openEnumerator(freshContext, null, indexListConfigs, client)) {
            freshEnumerator.run();

            List<ElasticsearchSourceSplit> delivered = freshContext.getAssignedSplits(0);
            Assertions.assertEquals(2, delivered.size());
            Assertions.assertEquals(Arrays.asList("logs-2026", "logs-2026"), toSplitIds(delivered));
            Assertions.assertEquals(
                    Arrays.asList("0:logs-*", "1:logs-2026"),
                    delivered.stream()
                            .map(ElasticsearchSourceSplit::getConfigIndexKey)
                            .collect(Collectors.toList()));
            Assertions.assertTrue(freshEnumerator.snapshotState(1L).getPendingSplit().isEmpty());
        }

        // Restoring the logs-* query split must skip duplicating it while keeping logs-2026 query
        // eligible.
        ElasticsearchConfig restoredQueryCfg = wildcardConfig.clone();
        restoredQueryCfg.setIndex("logs-2026");
        ElasticsearchSourceSplit restoredWildcardSplit =
                new ElasticsearchSourceSplit("logs-2026", restoredQueryCfg, "0:logs-*");

        DefaultSerializer<ElasticsearchSourceState> stateSerializer = new DefaultSerializer<>();
        ElasticsearchSourceState restoredState =
                stateSerializer.deserialize(
                        stateSerializer.serialize(
                                new ElasticsearchSourceState(true, Collections.emptyMap())));

        TestingContext restoredContext = new TestingContext(1);
        restoredContext.readers.clear();
        try (ElasticsearchSourceSplitEnumerator restoredEnumerator =
                openEnumerator(restoredContext, restoredState, indexListConfigs, client)) {
            restoredEnumerator.addSplitsBack(Collections.singletonList(restoredWildcardSplit), 0);
            restoredContext.readers.add(0);
            restoredEnumerator.registerReader(0);
            restoredEnumerator.run();

            List<ElasticsearchSourceSplit> restoredDelivered = restoredContext.getAssignedSplits(0);
            Assertions.assertEquals(2, restoredDelivered.size());
            Assertions.assertEquals(
                    Arrays.asList("0:logs-*", "1:logs-2026"),
                    restoredDelivered.stream()
                            .map(ElasticsearchSourceSplit::getConfigIndexKey)
                            .collect(Collectors.toList()));
            Assertions.assertTrue(restoredEnumerator.snapshotState(2L).getPendingSplit().isEmpty());
        }
    }

    @Test
    public void restoreShouldPreserveOverlappingLegacyQueriesAcrossUpgrade() throws Exception {
        ElasticsearchConfig rangeWildcard = createScrollConfig("logs-*");
        rangeWildcard.setQuery(
                Collections.singletonMap(
                        "range",
                        Collections.singletonMap("c_int", Collections.singletonMap("lt", 10))));
        ElasticsearchConfig rangeExact = createScrollConfig("logs-2026");
        rangeExact.setQuery(
                Collections.singletonMap(
                        "range",
                        Collections.singletonMap("c_int", Collections.singletonMap("gte", 10))));

        assertLegacyUpgradePairPreserved(
                rangeWildcard,
                rangeExact,
                s -> extractRangeOperator(s.getElasticsearchConfig().getQuery()),
                Arrays.asList("lt", "gte"));

        ElasticsearchConfig singleKeywordTerms = createScrollConfig("logs-*");
        singleKeywordTerms.setQuery(
                Collections.singletonMap(
                        "terms",
                        Collections.singletonMap("tag", Collections.singletonList("red,blue"))));
        ElasticsearchConfig splitKeywordsTerms = createScrollConfig("logs-2026");
        splitKeywordsTerms.setQuery(
                Collections.singletonMap(
                        "terms", Collections.singletonMap("tag", Arrays.asList("red", "blue"))));

        assertLegacyUpgradePairPreserved(
                singleKeywordTerms,
                splitKeywordsTerms,
                s -> extractTermsValues(s.getElasticsearchConfig().getQuery()),
                Arrays.asList(Collections.singletonList("red,blue"), Arrays.asList("red", "blue")));

        ElasticsearchConfig stringTerm = createScrollConfig("logs-*");
        stringTerm.setQuery(
                Collections.singletonMap(
                        "terms", Collections.singletonMap("tag", Collections.singletonList("1"))));
        ElasticsearchConfig intTerm = createScrollConfig("logs-2026");
        intTerm.setQuery(
                Collections.singletonMap(
                        "terms", Collections.singletonMap("tag", Collections.singletonList(1))));

        assertLegacyUpgradePairPreserved(
                stringTerm,
                intTerm,
                s -> extractTermsValues(s.getElasticsearchConfig().getQuery()),
                Arrays.asList(Collections.singletonList("1"), Collections.singletonList(1)));
    }

    private <T> void assertLegacyUpgradePairPreserved(
            ElasticsearchConfig wildcardConfig,
            ElasticsearchConfig exactConfig,
            Function<ElasticsearchSourceSplit, T> queryExtractor,
            List<T> expectedExtracted)
            throws Exception {
        List<ElasticsearchConfig> indexListConfigs = Arrays.asList(wildcardConfig, exactConfig);
        IndexDocsCount resolvedIndex = new IndexDocsCount();
        resolvedIndex.setIndex("logs-2026");
        resolvedIndex.setDocsCount(20L);

        EsRestClient client = Mockito.mock(EsRestClient.class);
        Mockito.when(client.getIndexDocsCount("logs-*"))
                .thenReturn(Collections.singletonList(resolvedIndex));
        Mockito.when(client.getIndexDocsCount("logs-2026"))
                .thenReturn(Collections.singletonList(resolvedIndex));

        ElasticsearchConfig legacyWildcardCfg = wildcardConfig.clone();
        legacyWildcardCfg.setIndex("logs-2026");
        ElasticsearchConfig legacyExactCfg = exactConfig.clone();
        legacyExactCfg.setIndex("logs-2026");

        // Pre-PR checkpoints have configIndexKey == null and identical splitId "logs-2026".
        ElasticsearchSourceSplit legacySplitA =
                new ElasticsearchSourceSplit("logs-2026", legacyWildcardCfg);
        ElasticsearchSourceSplit legacySplitB =
                new ElasticsearchSourceSplit("logs-2026", legacyExactCfg);

        DefaultSerializer<ElasticsearchSourceState> stateSerializer = new DefaultSerializer<>();
        DefaultSerializer<ElasticsearchSourceSplit> splitSerializer = new DefaultSerializer<>();
        Field restoredSplitKeysField =
                ElasticsearchSourceState.class.getDeclaredField("restoredSplitKeys");
        restoredSplitKeysField.setAccessible(true);

        // Case 1 (shouldEnumerate=false): addSplitsBack([a, b], 0) must keep both distinct queries.
        ElasticsearchSourceState legacyPendingState =
                new ElasticsearchSourceState(false, Collections.emptyMap());
        restoredSplitKeysField.set(legacyPendingState, null);
        ElasticsearchSourceState restoredPendingState =
                stateSerializer.deserialize(stateSerializer.serialize(legacyPendingState));
        ElasticsearchSourceSplit deserializedA =
                splitSerializer.deserialize(splitSerializer.serialize(legacySplitA));
        ElasticsearchSourceSplit deserializedB =
                splitSerializer.deserialize(splitSerializer.serialize(legacySplitB));
        Assertions.assertNull(deserializedA.getConfigIndexKey());
        Assertions.assertNull(deserializedB.getConfigIndexKey());

        TestingContext pendingContext = new TestingContext(1);
        pendingContext.readers.clear();
        try (ElasticsearchSourceSplitEnumerator pendingEnumerator =
                openEnumerator(pendingContext, restoredPendingState, indexListConfigs, client)) {
            pendingEnumerator.addSplitsBack(Arrays.asList(deserializedA, deserializedB), 0);
            pendingContext.readers.add(0);
            pendingEnumerator.registerReader(0);
            pendingEnumerator.run();

            List<ElasticsearchSourceSplit> delivered = pendingContext.getAssignedSplits(0);
            Assertions.assertEquals(2, delivered.size());
            Assertions.assertEquals(
                    expectedExtracted,
                    delivered.stream().map(queryExtractor).collect(Collectors.toList()));
            Assertions.assertTrue(pendingEnumerator.snapshotState(1L).getPendingSplit().isEmpty());
        }

        // Case 2 (shouldEnumerate=true): returning only the first leaves the second eligible from
        // discovery.
        ElasticsearchSourceState legacyDiscoveryState =
                new ElasticsearchSourceState(true, Collections.emptyMap());
        restoredSplitKeysField.set(legacyDiscoveryState, null);
        ElasticsearchSourceState restoredDiscoveryState =
                stateSerializer.deserialize(stateSerializer.serialize(legacyDiscoveryState));

        TestingContext discoveryContext = new TestingContext(1);
        discoveryContext.readers.clear();
        try (ElasticsearchSourceSplitEnumerator discoveryEnumerator =
                openEnumerator(
                        discoveryContext, restoredDiscoveryState, indexListConfigs, client)) {
            discoveryEnumerator.addSplitsBack(
                    Collections.singletonList(
                            splitSerializer.deserialize(splitSerializer.serialize(legacySplitA))),
                    0);
            discoveryContext.readers.add(0);
            discoveryEnumerator.registerReader(0);
            discoveryEnumerator.run();

            List<ElasticsearchSourceSplit> delivered = discoveryContext.getAssignedSplits(0);
            Assertions.assertEquals(2, delivered.size());
            Assertions.assertEquals(
                    expectedExtracted,
                    delivered.stream().map(queryExtractor).collect(Collectors.toList()));
            Assertions.assertTrue(
                    discoveryEnumerator.snapshotState(2L).getPendingSplit().isEmpty());
        }
    }

    @SuppressWarnings("unchecked")
    private static String extractRangeOperator(Map<String, Object> query) {
        Map<String, Object> range = (Map<String, Object>) query.get("range");
        Map<String, Object> field = (Map<String, Object>) range.get("c_int");
        return field.keySet().iterator().next();
    }

    @SuppressWarnings("unchecked")
    private static List<Object> extractTermsValues(Map<String, Object> query) {
        Map<String, Object> terms = (Map<String, Object>) query.get("terms");
        return (List<Object>) terms.get("tag");
    }

    @Test
    public void restoreShouldRemapOutOfRangePendingSplitsOnScaleDown() throws Exception {
        for (boolean shouldEnumerate : Arrays.asList(false, true)) {
            ElasticsearchConfig cfgA = createScrollConfig("idx-*");
            cfgA.setIndex("idx-a");
            ElasticsearchConfig cfgB = createScrollConfig("idx-*");
            cfgB.setIndex("idx-b");

            Map<Integer, List<ElasticsearchSourceSplit>> pending = new HashMap<>();
            pending.put(
                    0,
                    Collections.singletonList(
                            new ElasticsearchSourceSplit("idx-a", cfgA, "0:idx-*")));
            pending.put(
                    1,
                    Collections.singletonList(
                            new ElasticsearchSourceSplit("idx-b", cfgB, "0:idx-*")));
            ElasticsearchSourceState savedState =
                    new ElasticsearchSourceState(shouldEnumerate, pending);

            DefaultSerializer<ElasticsearchSourceState> serializer = new DefaultSerializer<>();
            ElasticsearchSourceState restoredState =
                    serializer.deserialize(serializer.serialize(savedState));

            IndexDocsCount docA = new IndexDocsCount();
            docA.setIndex("idx-a");
            docA.setDocsCount(10L);
            IndexDocsCount docB = new IndexDocsCount();
            docB.setIndex("idx-b");
            docB.setDocsCount(20L);
            EsRestClient client = Mockito.mock(EsRestClient.class);
            Mockito.when(client.getIndexDocsCount("idx-*")).thenReturn(Arrays.asList(docA, docB));

            TestingContext scaledContext = new TestingContext(1);
            scaledContext.readers.clear();
            try (ElasticsearchSourceSplitEnumerator enumerator =
                    openEnumerator(
                            scaledContext,
                            restoredState,
                            Collections.singletonList(createScrollConfig("idx-*")),
                            client)) {
                scaledContext.readers.add(0);
                enumerator.registerReader(0);
                enumerator.run();

                Assertions.assertEquals(
                        Arrays.asList("idx-a", "idx-b"),
                        toSplitIds(scaledContext.getAssignedSplits(0)));
                Assertions.assertEquals(
                        Collections.singletonList(0), scaledContext.completedReaders);
                Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplit().isEmpty());
            }
        }
    }

    @Test
    public void restoreLegacyPendingWithShouldEnumerateTrueShouldNotDuplicateAfterRegistration()
            throws Exception {
        ElasticsearchConfig cfgA = createScrollConfig("idx-*");
        cfgA.setIndex("idx-a");
        ElasticsearchConfig cfgB = createScrollConfig("idx-*");
        cfgB.setIndex("idx-b");

        Map<Integer, List<ElasticsearchSourceSplit>> legacyPending = new HashMap<>();
        legacyPending.put(
                0, Collections.singletonList(new ElasticsearchSourceSplit("idx-a", cfgA)));
        legacyPending.put(
                1, Collections.singletonList(new ElasticsearchSourceSplit("idx-b", cfgB)));
        ElasticsearchSourceState legacyState = new ElasticsearchSourceState(true, legacyPending);
        Field restoredSplitKeysField =
                ElasticsearchSourceState.class.getDeclaredField("restoredSplitKeys");
        restoredSplitKeysField.setAccessible(true);
        restoredSplitKeysField.set(legacyState, null);
        Field restoredSplitCountsField =
                ElasticsearchSourceState.class.getDeclaredField("restoredSplitCounts");
        restoredSplitCountsField.setAccessible(true);
        restoredSplitCountsField.set(legacyState, null);

        DefaultSerializer<ElasticsearchSourceState> serializer = new DefaultSerializer<>();
        ElasticsearchSourceState restoredState =
                serializer.deserialize(serializer.serialize(legacyState));
        Assertions.assertTrue(restoredState.getRestoredSplitKeys().isEmpty());

        IndexDocsCount docA = new IndexDocsCount();
        docA.setIndex("idx-a");
        docA.setDocsCount(10L);
        IndexDocsCount docB = new IndexDocsCount();
        docB.setIndex("idx-b");
        docB.setDocsCount(20L);
        EsRestClient client = Mockito.mock(EsRestClient.class);
        Mockito.when(client.getIndexDocsCount("idx-*")).thenReturn(Arrays.asList(docA, docB));

        TestingContext context = new TestingContext(2);
        context.readers.clear();
        try (ElasticsearchSourceSplitEnumerator enumerator =
                openEnumerator(
                        context,
                        restoredState,
                        Collections.singletonList(createScrollConfig("idx-*")),
                        client)) {
            context.readers.add(0);
            enumerator.registerReader(0);
            context.readers.add(1);
            enumerator.registerReader(1);

            Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplit().isEmpty());

            enumerator.run();

            Assertions.assertEquals(
                    Collections.singletonList("idx-a"), toSplitIds(context.getAssignedSplits(0)));
            Assertions.assertEquals(
                    Collections.singletonList("idx-b"), toSplitIds(context.getAssignedSplits(1)));
            Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
        }
    }

    @Test
    public void addSplitsBackShouldPreserveDuplicateLegacyIndexListQueriesAndStayIdempotent()
            throws Exception {
        ElasticsearchConfig cfgWildcard = createScrollConfig("idx-*");
        ElasticsearchConfig cfgExact = createScrollConfig("idx-a");
        List<ElasticsearchConfig> indexListConfigs = Arrays.asList(cfgWildcard, cfgExact);

        IndexDocsCount docA = new IndexDocsCount();
        docA.setIndex("idx-a");
        docA.setDocsCount(10L);
        EsRestClient client = Mockito.mock(EsRestClient.class);
        Mockito.when(client.getIndexDocsCount("idx-*")).thenReturn(Collections.singletonList(docA));
        Mockito.when(client.getIndexDocsCount("idx-a")).thenReturn(Collections.singletonList(docA));

        ElasticsearchConfig legacyCfgA = cfgWildcard.clone();
        legacyCfgA.setIndex("idx-a");
        ElasticsearchConfig legacyCfgB = cfgExact.clone();
        legacyCfgB.setIndex("idx-a");
        DefaultSerializer<ElasticsearchSourceSplit> splitSerializer = new DefaultSerializer<>();
        ElasticsearchSourceSplit legacyA =
                splitSerializer.deserialize(
                        splitSerializer.serialize(
                                new ElasticsearchSourceSplit("idx-a", legacyCfgA)));
        ElasticsearchSourceSplit legacyB =
                splitSerializer.deserialize(
                        splitSerializer.serialize(
                                new ElasticsearchSourceSplit("idx-a", legacyCfgB)));

        for (int retriesBeforeRegister : Arrays.asList(1, 2)) {
            ElasticsearchSourceState state =
                    new ElasticsearchSourceState(false, Collections.emptyMap());
            TestingContext context = new TestingContext(1);
            context.readers.clear();
            try (ElasticsearchSourceSplitEnumerator enumerator =
                    openEnumerator(context, state, indexListConfigs, client)) {
                for (int i = 0; i < retriesBeforeRegister; i++) {
                    enumerator.addSplitsBack(Arrays.asList(legacyA, legacyB), 0);
                }
                Assertions.assertEquals(2, enumerator.currentUnassignedSplitSize());
                context.readers.add(0);
                enumerator.registerReader(0);
                enumerator.run();

                Assertions.assertEquals(
                        Arrays.asList("idx-a", "idx-a"), toSplitIds(context.getAssignedSplits(0)));
                Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplit().isEmpty());
            }
        }

        // Also when shouldEnumerate=true with one legacy split already restored, discovery only
        // consumes one matching occurrence and still delivers the second config entry.
        ElasticsearchSourceState discoveryState =
                new ElasticsearchSourceState(true, Collections.emptyMap());
        TestingContext discoveryContext = new TestingContext(1);
        discoveryContext.readers.clear();
        try (ElasticsearchSourceSplitEnumerator enumerator =
                openEnumerator(discoveryContext, discoveryState, indexListConfigs, client)) {
            enumerator.addSplitsBack(Collections.singletonList(legacyA), 0);
            discoveryContext.readers.add(0);
            enumerator.registerReader(0);
            enumerator.run();

            Assertions.assertEquals(
                    Arrays.asList("idx-a", "idx-a"),
                    toSplitIds(discoveryContext.getAssignedSplits(0)));
            Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
        }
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

        addPendingSplits(enumerator, buildSplits(2));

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

    private void addPendingSplits(
            ElasticsearchSourceSplitEnumerator enumerator, List<ElasticsearchSourceSplit> splits)
            throws Exception {
        Method addPendingSplit =
                ElasticsearchSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", java.util.Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, splits);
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

    private static ElasticsearchConfig createScrollConfig(String index) {
        ElasticsearchConfig cfg = new ElasticsearchConfig();
        cfg.setIndex(index);
        cfg.setSource(Collections.emptyList());
        cfg.setQuery(Collections.emptyMap());
        cfg.setScrollTime("1m");
        cfg.setScrollSize(10);
        cfg.setSearchType(SearchTypeEnum.DSL);
        cfg.setSearchApiType(SearchApiTypeEnum.SCROLL);
        cfg.setCatalogTable(
                CatalogTable.of(
                        TableIdentifier.of("default", "db", "tbl"),
                        TableSchema.builder().build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        ""));
        return cfg;
    }

    private static ElasticsearchSourceSplitEnumerator openEnumerator(
            TestingContext context,
            ElasticsearchSourceState state,
            List<ElasticsearchConfig> configs,
            EsRestClient client) {
        ElasticsearchSourceSplitEnumerator enumerator =
                new ElasticsearchSourceSplitEnumerator(context, state, null, configs);
        try (MockedStatic<EsRestClient> factory = Mockito.mockStatic(EsRestClient.class)) {
            factory.when(() -> EsRestClient.createInstance(Mockito.any())).thenReturn(client);
            enumerator.open();
        }
        return enumerator;
    }

    private static void injectEsRestClient(ElasticsearchSourceReader reader, EsRestClient client)
            throws Exception {
        Field esRestClientField = ElasticsearchSourceReader.class.getDeclaredField("esRestClient");
        esRestClientField.setAccessible(true);
        esRestClientField.set(reader, client);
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
