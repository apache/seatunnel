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

package org.apache.seatunnel.engine.server.common.statestore.metrics.hazelcast;

import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.ReadOnly;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.MapListener;

import java.lang.reflect.Field;
import java.util.AbstractMap;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

class HazelcastMetricsSnapshotStateStoreTest {

    private static final String METRIC_NAME = "test.metric";
    private static HazelcastInstance hazelcastInstance;

    private static synchronized HazelcastInstance hazelcast() {
        if (hazelcastInstance == null) {
            Config config = new Config();
            config.setClusterName("HazelcastMetricsSnapshotStateStoreTest-" + System.nanoTime());
            hazelcastInstance = Hazelcast.newHazelcastInstance(config);
        }
        return hazelcastInstance;
    }

    @SuppressWarnings("unchecked")
    private static IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> observedMap(
            String name) {
        return mock(IMap.class, delegatesTo(hazelcast().getMap(name)));
    }

    @AfterAll
    static void afterAll() {
        if (hazelcastInstance != null) {
            hazelcastInstance.shutdown();
        }
    }

    @Test
    void mergeShouldStoreAndOverwriteSnapshots() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-merge");
        TaskLocation first = taskLocation(1L, 10, 100L, 0L, 0);
        TaskLocation samePipeline = taskLocation(1L, 10, 101L, 0L, 0);
        TaskLocation differentJob = taskLocation(2L, 10, 100L, 0L, 0);
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = snapshot(first, 1);
        snapshot.put(samePipeline, metricsContextWithCounterValue(2));
        snapshot.put(differentJob, metricsContextWithCounterValue(3));

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            store.merge(snapshot);

            assertCounterValue(1, store.get(first));
            assertCounterValue(2, store.get(samePipeline));
            assertCounterValue(3, store.get(differentJob));
            assertStats(store, 3, 2);

            store.merge(snapshot(first, 4));

            assertCounterValue(4, store.get(first));
            assertCounterValue(2, store.get(samePipeline));
            assertCounterValue(3, store.get(differentJob));
            assertStats(store, 3, 2);
        }
    }

    @Test
    void removeShouldDeleteSingleTaskSnapshot() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-remove");
        TaskLocation first = taskLocation(2L, 20, 200L, 0L, 0);
        TaskLocation second = taskLocation(2L, 20, 201L, 0L, 0);
        PipelineLocation pipeline = first.getTaskGroupLocation().getPipelineLocation();
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = snapshot(first, 10);
        snapshot.put(second, metricsContextWithCounterValue(20));

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            store.merge(snapshot);
            store.remove(first);

            assertNull(store.get(first));
            assertCounterValue(20, store.get(second));
            assertTrue(store.containsPipeline(pipeline));
            assertStats(store, 1, 1);

            store.remove(second);

            assertNull(store.get(second));
            assertFalse(iMap.containsKey(pipeline));
            assertStats(store, 0, 0);
        }
    }

    @Test
    void removeShouldNotWriteBackForMissingTaskOrPipeline() {
        TaskLocation kept = taskLocation(2L, 20, 200L, 0L, 0);
        TaskLocation missing = taskLocation(2L, 20, 201L, 0L, 0);
        PipelineLocation pipeline = kept.getTaskGroupLocation().getPipelineLocation();
        Map<TaskLocation, SeaTunnelMetricsContext> immutable =
                Collections.unmodifiableMap(snapshot(kept, 10));
        Map.Entry<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> existing =
                spy(new AbstractMap.SimpleEntry<>(pipeline, immutable));
        Map.Entry<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> absent =
                spy(new AbstractMap.SimpleEntry<>(pipeline, null));
        RemoveTaskMetricsEntryProcessor processor = new RemoveTaskMetricsEntryProcessor(missing);

        assertNull(processor.process(existing));
        assertNull(processor.process(absent));

        verify(existing, never()).setValue(any());
        verify(absent, never()).setValue(any());
        assertCounterValue(10, existing.getValue().get(kept));
    }

    @Test
    void removePipelineShouldDeleteOnlyMatchingPipelineSnapshots() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                observedMap("metrics-snapshot-remove-pipeline");
        PipelineLocation pipelineToRemove = new PipelineLocation(3L, 30);
        PipelineLocation pipelineToKeep = new PipelineLocation(3L, 31);
        TaskLocation removedOne = taskLocation(3L, 30, 300L, 0L, 0);
        TaskLocation removedTwo = taskLocation(3L, 30, 301L, 0L, 0);
        TaskLocation kept = taskLocation(3L, 31, 302L, 0L, 0);
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = snapshot(removedOne, 100);
        snapshot.put(removedTwo, metricsContextWithCounterValue(200));
        snapshot.put(kept, metricsContextWithCounterValue(300));

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            store.merge(snapshot);
            assertStats(store, 3, 2);
            verify(iMap, never()).addEntryListener(any(MapListener.class), eq(true));
            clearInvocations(iMap);

            store.removePipeline(pipelineToRemove);
            assertFalse(store.containsPipeline(pipelineToRemove));
            assertTrue(store.containsPipeline(pipelineToKeep));

            verify(iMap).delete(pipelineToRemove);
            verify(iMap).containsKey(pipelineToRemove);
            verify(iMap).containsKey(pipelineToKeep);
            verifyNoMoreInteractions(iMap);

            assertNull(store.get(removedOne));
            assertNull(store.get(removedTwo));
            assertCounterValue(300, store.get(kept));
            assertStats(store, 1, 1);
        }
    }

    @Test
    void getShouldReturnOnlyRequestedTaskAndHandleMissingEntries() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                observedMap("metrics-snapshot-get");
        TaskLocation requested = taskLocation(3L, 30, 300L, 0L, 0);
        TaskLocation samePipeline = taskLocation(3L, 30, 301L, 0L, 0);
        TaskLocation missingTask = taskLocation(3L, 30, 302L, 0L, 0);
        TaskLocation missingPipeline = taskLocation(3L, 31, 300L, 0L, 0);
        PipelineLocation pipeline = requested.getTaskGroupLocation().getPipelineLocation();
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = snapshot(requested, 1);
        snapshot.put(samePipeline, metricsContextWithCounterValue(2));

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            store.merge(snapshot);
            clearInvocations(iMap);

            assertCounterValue(1, store.get(requested));
            assertNull(store.get(missingTask));
            assertNull(store.get(missingPipeline));

            verify(iMap, times(2))
                    .executeOnKey(eq(pipeline), isA(GetTaskMetricsEntryProcessor.class));
            verify(iMap)
                    .executeOnKey(
                            eq(missingPipeline.getTaskGroupLocation().getPipelineLocation()),
                            isA(GetTaskMetricsEntryProcessor.class));
            verifyNoMoreInteractions(iMap);
        }
    }

    @Test
    void getShouldRejectTaskWithoutTaskGroupLocation() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-missing-task-group");

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            NullPointerException exception =
                    assertThrows(NullPointerException.class, () -> store.get(new TaskLocation()));
            assertEquals("Task location must have a task group location", exception.getMessage());
        }
    }

    @Test
    void sizeShouldCountPreexistingTaskSnapshotsInsteadOfPipelineKeys() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-size");
        TaskLocation first = taskLocation(4L, 40, 400L, 0L, 0);
        TaskLocation second = taskLocation(4L, 40, 401L, 0L, 1);
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = snapshot(first, 1);
        snapshot.put(second, metricsContextWithCounterValue(2));
        iMap.set(first.getTaskGroupLocation().getPipelineLocation(), snapshot);

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            assertEquals(1, iMap.size());
            // Pre-existing entries are seeded by the activation-time refresh, not by construction.
            store.refreshStats();
            assertStats(store, 2, 1);
        }
    }

    @Test
    void statsShouldIgnorePreexistingEmptyEntry() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-empty-entry");
        iMap.set(new PipelineLocation(4L, 40), Collections.emptyMap());

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            assertEquals(0, store.size());
            assertEquals(0, store.activePartitionKeyCount());
            assertTrue(store.isEmpty());
        }
    }

    @Test
    void statsShouldStopCountingPipelineWhenItsLastTaskIsRemoved() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-entry-becomes-empty");
        TaskLocation task = taskLocation(4L, 40, 400L, 0L, 0);
        PipelineLocation pipeline = task.getTaskGroupLocation().getPipelineLocation();
        iMap.set(pipeline, snapshot(task, 1));

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            store.refreshStats();
            assertStats(store, 1, 1);

            store.remove(task);

            assertStats(store, 0, 0);
            assertFalse(iMap.containsKey(pipeline));
        }
    }

    @Test
    void statsShouldRefreshFromPipelineEntriesWhenCoordinatorTakesOver() {
        String mapName = "metrics-snapshot-coordinator-takeover";
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap(mapName);
        IMap<Long, Map<TaskLocation, SeaTunnelMetricsContext>> legacyMap =
                hazelcast().getMap(mapName);
        TaskLocation oldTask = taskLocation(4L, 40, 400L, 0L, 0);
        TaskLocation newTask = taskLocation(4L, 41, 410L, 0L, 0);
        TaskLocation sibling = taskLocation(4L, 41, 411L, 0L, 0);
        legacyMap.set(0L, snapshot(oldTask, 1));

        try (HazelcastMetricsSnapshotStateStore previousCoordinator =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            assertStats(previousCoordinator, 0, 0);
            previousCoordinator.merge(snapshot(oldTask, 1));
            try (HazelcastMetricsSnapshotStateStore nextCoordinator =
                    new HazelcastMetricsSnapshotStateStore(iMap)) {
                // Seeding belongs to the activation-time refresh, not to the constructor, so the
                // first authoritative state access is not queued behind a distributed scan.
                assertStats(nextCoordinator, 0, 0);
                nextCoordinator.refreshStats();
                assertStats(nextCoordinator, 1, 1);
                previousCoordinator.removePipeline(
                        oldTask.getTaskGroupLocation().getPipelineLocation());
                Map<TaskLocation, SeaTunnelMetricsContext> updated = snapshot(newTask, 2);
                updated.putAll(snapshot(sibling, 3));
                previousCoordinator.merge(updated);

                nextCoordinator.refreshStats();

                assertStats(nextCoordinator, 2, 1);
            }
        }
    }

    @Test
    void constructionShouldNotScanTheMetricsMap() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                observedMap("metrics-snapshot-no-constructor-scan");
        TaskLocation task = taskLocation(7L, 70, 700L, 0L, 0);
        iMap.set(task.getTaskGroupLocation().getPipelineLocation(), snapshot(task, 1));

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            // Building the store must not run the distributed scan: the store families share the
            // state-store initialization monitor, so the scan would delay the first authoritative
            // access of the checkpoint counter on a fresh member.
            verify(iMap, never()).forEach(any(BiConsumer.class));
            assertStats(store, 0, 0);

            store.refreshStats();

            verify(iMap, times(1)).forEach(any(BiConsumer.class));
            assertStats(store, 1, 1);
        }
    }

    @Test
    void removalThatCompletesDuringTheScanMustNotBeRestoredByTheSnapshot() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> realMap =
                hazelcast().getMap("metrics-snapshot-removal-race");
        TaskLocation kept = taskLocation(8L, 80, 800L, 0L, 0);
        TaskLocation removed = taskLocation(9L, 90, 900L, 0L, 0);
        realMap.set(kept.getTaskGroupLocation().getPipelineLocation(), snapshot(kept, 1));
        realMap.set(removed.getTaskGroupLocation().getPipelineLocation(), snapshot(removed, 1));
        PipelineLocation removedPipeline = removed.getTaskGroupLocation().getPipelineLocation();

        @SuppressWarnings("unchecked")
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                mock(IMap.class, delegatesTo(realMap));
        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            store.refreshStats();
            assertStats(store, 2, 2);
            clearInvocations(iMap);

            AtomicBoolean raced = new AtomicBoolean();
            doAnswer(
                            invocation -> {
                                // The scan already read both pipelines here; the removal of the
                                // finished pipeline completes before the counter swap.
                                BiConsumer<
                                                PipelineLocation,
                                                Map<TaskLocation, SeaTunnelMetricsContext>>
                                        scanner = invocation.getArgument(0);
                                realMap.forEach(scanner);
                                if (raced.compareAndSet(false, true)) {
                                    store.removePipeline(removedPipeline);
                                }
                                return null;
                            })
                    .when(iMap)
                    .forEach(any(BiConsumer.class));

            store.refreshStats();

            // The removed pipeline must not reappear from the snapshot that predates its removal.
            assertStats(store, 1, 1);
            // Only the pipeline that mutated during the scan is dropped, so a single scan is
            // enough.
            verify(iMap, times(1)).forEach(any(BiConsumer.class));
        }
    }

    @Test
    void failedInvocationThatWasAppliedRemotelyMustInvalidateTheOverlappingScan() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> realMap =
                hazelcast().getMap("metrics-snapshot-failed-invocation");
        TaskLocation kept = taskLocation(12L, 120, 1200L, 0L, 0);
        TaskLocation removed = taskLocation(13L, 130, 1300L, 0L, 0);
        realMap.set(kept.getTaskGroupLocation().getPipelineLocation(), snapshot(kept, 1));
        realMap.set(removed.getTaskGroupLocation().getPipelineLocation(), snapshot(removed, 1));
        PipelineLocation removedPipeline = removed.getTaskGroupLocation().getPipelineLocation();

        @SuppressWarnings("unchecked")
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                mock(IMap.class, delegatesTo(realMap));
        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            // The invocation is applied on the partition owner but fails on the caller, for example
            // because the member left while the response was in flight.
            doAnswer(
                            invocation -> {
                                realMap.delete(removedPipeline);
                                throw new IllegalStateException("the owning member left");
                            })
                    .when(iMap)
                    .delete(removedPipeline);
            AtomicBoolean raced = new AtomicBoolean();
            doAnswer(
                            invocation -> {
                                BiConsumer<
                                                PipelineLocation,
                                                Map<TaskLocation, SeaTunnelMetricsContext>>
                                        scanner = invocation.getArgument(0);
                                realMap.forEach(scanner);
                                if (raced.compareAndSet(false, true)) {
                                    assertThrows(
                                            IllegalStateException.class,
                                            () -> store.removePipeline(removedPipeline));
                                }
                                return null;
                            })
                    .when(iMap)
                    .forEach(any(BiConsumer.class));

            store.refreshStats();

            // The scan read the pipeline before the removal was applied, so the failed mutation
            // must
            // still invalidate it.
            assertStats(store, 1, 1);
        }
    }

    @Test
    void removalAlreadyInFlightMustNotBeOverwrittenByTheScan() throws Exception {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> realMap =
                hazelcast().getMap("metrics-snapshot-removal-in-flight");
        TaskLocation kept = taskLocation(10L, 100, 1000L, 0L, 0);
        TaskLocation removed = taskLocation(11L, 110, 1100L, 0L, 0);
        realMap.set(kept.getTaskGroupLocation().getPipelineLocation(), snapshot(kept, 1));
        realMap.set(removed.getTaskGroupLocation().getPipelineLocation(), snapshot(removed, 1));
        PipelineLocation removedPipeline = removed.getTaskGroupLocation().getPipelineLocation();

        @SuppressWarnings("unchecked")
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                mock(IMap.class, delegatesTo(realMap));
        CountDownLatch removalEntered = new CountDownLatch(1);
        CountDownLatch releaseRemoval = new CountDownLatch(1);
        CountDownLatch firstScanFinished = new CountDownLatch(1);
        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            // The mutation is parked inside its map call, so the refresh reads the version before
            // the mutation finishes and scans the value that predates it.
            doAnswer(
                            invocation -> {
                                removalEntered.countDown();
                                assertTrue(
                                        releaseRemoval.await(10, TimeUnit.SECONDS),
                                        "the test must release the in-flight removal");
                                realMap.delete(removedPipeline);
                                return null;
                            })
                    .when(iMap)
                    .delete(removedPipeline);
            AtomicBoolean scanned = new AtomicBoolean();
            doAnswer(
                            invocation -> {
                                BiConsumer<
                                                PipelineLocation,
                                                Map<TaskLocation, SeaTunnelMetricsContext>>
                                        scanner = invocation.getArgument(0);
                                realMap.forEach(scanner);
                                if (scanned.compareAndSet(false, true)) {
                                    firstScanFinished.countDown();
                                }
                                return null;
                            })
                    .when(iMap)
                    .forEach(any(BiConsumer.class));

            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                Future<?> removal = executor.submit(() -> store.removePipeline(removedPipeline));
                assertTrue(
                        removalEntered.await(10, TimeUnit.SECONDS),
                        "the removal must be parked inside its map call");
                Future<?> refresh = executor.submit(store::refreshStats);
                assertTrue(
                        firstScanFinished.await(10, TimeUnit.SECONDS),
                        "the refresh must finish reading the map before the removal completes");
                releaseRemoval.countDown();
                removal.get(10, TimeUnit.SECONDS);
                refresh.get(10, TimeUnit.SECONDS);
            } finally {
                releaseRemoval.countDown();
                executor.shutdownNow();
            }

            // Publishing the scan that still contained the pipeline would overwrite the removal.
            assertStats(store, 1, 1);
            // A single scan is enough: the pipeline that mutated while it ran is dropped from the
            // published counts, and the removal keeps the counters it applied itself.
            verify(iMap, times(1)).forEach(any(BiConsumer.class));
        }
    }

    @Test
    void statsMayBeStaleAfterInFlightReportToPreviousMaster() {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-in-flight-report");
        TaskLocation task = taskLocation(6L, 60, 600L, 0L, 0);

        try (HazelcastMetricsSnapshotStateStore previousMaster =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            try (HazelcastMetricsSnapshotStateStore successor =
                    new HazelcastMetricsSnapshotStateStore(iMap)) {
                successor.refreshStats();
                assertStats(successor, 0, 0);

                // A report already in flight to the previous master mutates the shared IMap but
                // only updates the previous master's local counters.
                previousMaster.merge(snapshot(task, 1));
                assertStats(previousMaster, 1, 1);

                // The successor's observability gauges stay stale until its next refresh or
                // mutation; no control-plane decision depends on them.
                assertStats(successor, 0, 0);
                successor.refreshStats();
                assertStats(successor, 1, 1);
            }
        }
    }

    @Test
    void entryProcessorsShouldRoundTripThroughTaskDataSerializerHook() {
        InternalSerializationService serializationService =
                new DefaultSerializationServiceBuilder().build();
        TaskLocation target = taskLocation(5L, 50, 500L, 0L, 0);
        TaskLocation kept = taskLocation(5L, 50, 501L, 0L, 1);
        Map<TaskLocation, SeaTunnelMetricsContext> existing = snapshot(kept, 2);
        Map.Entry<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> entry =
                new AbstractMap.SimpleEntry<>(
                        target.getTaskGroupLocation().getPipelineLocation(), existing);
        try {
            MergeTaskMetricsEntryProcessor merge =
                    roundTrip(
                            serializationService,
                            new MergeTaskMetricsEntryProcessor(snapshot(target, 1)));
            GetTaskMetricsEntryProcessor get =
                    roundTrip(serializationService, new GetTaskMetricsEntryProcessor(target));
            RemoveTaskMetricsEntryProcessor remove =
                    roundTrip(serializationService, new RemoveTaskMetricsEntryProcessor(target));

            assertEquals(2, merge.process(entry));
            assertSame(existing, entry.getValue());
            assertTrue(get instanceof ReadOnly);
            assertNull(get.getBackupProcessor());
            assertCounterValue(1, get.process(entry));
            assertEquals(1, remove.process(entry));
            assertNull(get.process(entry));
            assertCounterValue(2, entry.getValue().get(kept));
        } finally {
            serializationService.dispose();
        }
    }

    @Test
    void mergeShouldPreserveConcurrentPipelineCreation() throws Exception {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-concurrent-create");
        TaskLocation first = taskLocation(5L, 50, 500L, 0L, 0);
        TaskLocation second = taskLocation(5L, 50, 501L, 0L, 0);

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            runConcurrently(
                    () -> store.merge(snapshot(first, 1)), () -> store.merge(snapshot(second, 2)));

            assertCounterValue(1, store.get(first));
            assertCounterValue(2, store.get(second));
            assertStats(store, 2, 1);
        }
    }

    @ParameterizedTest
    @EnumSource(Mutation.class)
    void mutationShouldPreserveConcurrentSnapshots(Mutation mutation) throws Exception {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-concurrent-update-" + mutation);
        TaskLocation target = taskLocation(7L, 70, 700L, 0L, 0);
        int pipelineId = mutation == Mutation.REMOVE_PIPELINE ? 71 : 70;

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            store.merge(snapshot(target, 1));
            int updates = 32;
            runConcurrently(
                    () -> applyMutation(store, target, mutation),
                    () -> {
                        for (int i = 0; i < updates; i++) {
                            TaskLocation concurrent = taskLocation(7L, pipelineId, 701L, i, 0);
                            store.merge(snapshot(concurrent, i));
                        }
                    });

            for (int i = 0; i < updates; i++) {
                assertCounterValue(i, store.get(taskLocation(7L, pipelineId, 701L, i, 0)));
            }
            if (mutation == Mutation.MERGE) {
                assertCounterValue(100, store.get(target));
                assertStats(store, updates + 1, 1);
            } else {
                assertNull(store.get(target));
                assertStats(store, updates, 1);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Mutation.class)
    void mutationShouldUseOneMapOperation(Mutation mutation) {
        @SuppressWarnings("unchecked")
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap = mock(IMap.class);
        TaskLocation target = taskLocation(9L, 90, 900L, 0L, 0);
        PipelineLocation pipeline = target.getTaskGroupLocation().getPipelineLocation();

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            clearInvocations(iMap);
            applyMutation(store, target, mutation);

            switch (mutation) {
                case MERGE:
                    verify(iMap)
                            .executeOnKey(eq(pipeline), isA(MergeTaskMetricsEntryProcessor.class));
                    break;
                case REMOVE_TASK:
                    verify(iMap)
                            .executeOnKey(eq(pipeline), isA(RemoveTaskMetricsEntryProcessor.class));
                    break;
                case REMOVE_PIPELINE:
                    verify(iMap).delete(pipeline);
                    break;
            }
            verifyNoMoreInteractions(iMap);
        }
    }

    @ParameterizedTest
    @EnumSource(Mutation.class)
    void mutationShouldPreserveInterruption(Mutation mutation) {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-interrupted-" + mutation);
        TaskLocation target = taskLocation(10L, 100, 1000L, 0L, 0);
        iMap.set(target.getTaskGroupLocation().getPipelineLocation(), snapshot(target, 1));

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            Thread.currentThread().interrupt();
            try {
                assertThrows(
                        SeaTunnelEngineException.class,
                        () -> applyMutation(store, target, mutation));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            assertCounterValue(1, store.get(target));
        }
    }

    @ParameterizedTest
    @EnumSource(Mutation.class)
    void mutationShouldPropagateBackendFailure(Mutation mutation) {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                observedMap("metrics-snapshot-backend-failure-" + mutation);
        TaskLocation target = taskLocation(11L, 110, 1100L, 0L, 0);
        PipelineLocation pipeline = target.getTaskGroupLocation().getPipelineLocation();
        iMap.set(pipeline, snapshot(target, 1));
        IllegalStateException failure = new IllegalStateException("test backend failure");
        doThrow(failure).when(iMap).delete(pipeline);
        doThrow(failure)
                .when(iMap)
                .executeOnKey(eq(pipeline), argThat(processor -> !(processor instanceof ReadOnly)));

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            Throwable thrown =
                    assertThrows(
                            IllegalStateException.class,
                            () -> applyMutation(store, target, mutation));
            assertSame(failure, thrown);
            assertCounterValue(1, store.get(target));
        }
    }

    @Test
    void churnShouldNotRetainPerPipelineBookkeeping() throws Exception {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                hazelcast().getMap("metrics-snapshot-churn");
        // More pipelines than mutation-lock stripes, so per-pipeline lock or version maps would
        // necessarily grow past any fixed bound.
        int churnedPipelines = 3000;

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            for (int pipelineId = 0; pipelineId < churnedPipelines; pipelineId++) {
                TaskLocation task = taskLocation(14L, pipelineId, 1400L + pipelineId, 0L, 0);
                store.merge(snapshot(task, pipelineId));
                // A pipeline that never reported metrics must not retain bookkeeping either.
                store.removePipeline(new PipelineLocation(14L, churnedPipelines + pipelineId));
                store.removePipeline(task.getTaskGroupLocation().getPipelineLocation());
            }

            assertStats(store, 0, 0);
            // No refresh and no close ran, so any retained per-pipeline state is a leak: every map
            // the store owns must be empty once no pipeline is live, and no scan marker set may be
            // installed.
            for (Field field : HazelcastMetricsSnapshotStateStore.class.getDeclaredFields()) {
                field.setAccessible(true);
                if (Map.class.isAssignableFrom(field.getType())) {
                    Object value = field.get(store);
                    assertTrue(((Map<?, ?>) value).isEmpty(), field.getName() + " must be empty");
                }
            }
            assertNull(scanMarkerField().get(store), "no scan ran, so no marker set may exist");
        }
    }

    @Test
    void overlappingRefreshesAreSerialized() throws Exception {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> realMap =
                hazelcast().getMap("metrics-snapshot-overlapping-refresh");
        TaskLocation kept = taskLocation(16L, 160, 1600L, 0L, 0);
        TaskLocation removed = taskLocation(17L, 170, 1700L, 0L, 0);
        realMap.set(kept.getTaskGroupLocation().getPipelineLocation(), snapshot(kept, 1));
        realMap.set(removed.getTaskGroupLocation().getPipelineLocation(), snapshot(removed, 1));
        PipelineLocation removedPipeline = removed.getTaskGroupLocation().getPipelineLocation();

        @SuppressWarnings("unchecked")
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                mock(IMap.class, delegatesTo(realMap));
        CountDownLatch firstScanRead = new CountDownLatch(1);
        CountDownLatch releaseFirstScan = new CountDownLatch(1);
        AtomicInteger scans = new AtomicInteger();
        doAnswer(
                        invocation -> {
                            BiConsumer<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>>
                                    scanner = invocation.getArgument(0);
                            realMap.forEach(scanner);
                            if (scans.incrementAndGet() == 1) {
                                // The first scan already read both pipelines; it stays parked
                                // until the test lets it publish.
                                firstScanRead.countDown();
                                assertTrue(
                                        releaseFirstScan.await(10, TimeUnit.SECONDS),
                                        "the test must release the first scan");
                            } else {
                                // The scan-scoped markers cannot track two overlapping scans, so
                                // a second scan may only start once the first was released.
                                assertEquals(
                                        0L,
                                        releaseFirstScan.getCount(),
                                        "the refreshes must be serialized");
                            }
                            return null;
                        })
                .when(iMap)
                .forEach(any(BiConsumer.class));

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            Future<?> first = executor.submit(store::refreshStats);
            assertTrue(
                    firstScanRead.await(10, TimeUnit.SECONDS),
                    "the first scan must read the map before the test continues");
            // The removal completes between the first scan's read and its publication.
            store.removePipeline(removedPipeline);
            Future<?> second = executor.submit(store::refreshStats);
            releaseFirstScan.countDown();
            first.get(10, TimeUnit.SECONDS);
            second.get(10, TimeUnit.SECONDS);

            // The parked first scan read the removed pipeline, and the removal recorded its
            // marker, so neither the first nor the second publication may resurrect it.
            assertStats(store, 1, 1);
            assertEquals(2, scans.get());
            assertNull(scanMarkerField().get(store));
        } finally {
            releaseFirstScan.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void scanFailureMustReleaseTheScanTrackingState() throws Exception {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> realMap =
                hazelcast().getMap("metrics-snapshot-scan-failure");
        TaskLocation task = taskLocation(15L, 150, 1500L, 0L, 0);
        realMap.set(task.getTaskGroupLocation().getPipelineLocation(), snapshot(task, 1));

        @SuppressWarnings("unchecked")
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                mock(IMap.class, delegatesTo(realMap));
        AtomicBoolean failedOnce = new AtomicBoolean();
        doAnswer(
                        invocation -> {
                            if (failedOnce.compareAndSet(false, true)) {
                                throw new IllegalStateException("the scan failed");
                            }
                            BiConsumer<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>>
                                    scanner = invocation.getArgument(0);
                            realMap.forEach(scanner);
                            return null;
                        })
                .when(iMap)
                .forEach(any(BiConsumer.class));

        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            assertThrows(IllegalStateException.class, store::refreshStats);

            // The marker set must not survive a failed scan: nothing consumes it any more, so
            // every later mutation would be recorded forever.
            assertNull(scanMarkerField().get(store));

            // A later refresh still works, publishes the authoritative scan and clears the
            // markers again.
            store.merge(snapshot(task, 2));
            store.refreshStats();
            assertStats(store, 1, 1);
            assertNull(scanMarkerField().get(store));
        }
    }

    @Test
    void refreshAlreadyInFlightMustNotRepublishCountersAfterClose() throws Exception {
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> realMap =
                hazelcast().getMap("metrics-snapshot-close-during-refresh");
        TaskLocation kept = taskLocation(18L, 180, 1800L, 0L, 0);
        TaskLocation other = taskLocation(19L, 190, 1900L, 0L, 0);

        @SuppressWarnings("unchecked")
        IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> iMap =
                mock(IMap.class, delegatesTo(realMap));
        CountDownLatch scanRead = new CountDownLatch(1);
        CountDownLatch releaseScan = new CountDownLatch(1);
        doAnswer(
                        invocation -> {
                            BiConsumer<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>>
                                    scanner = invocation.getArgument(0);
                            realMap.forEach(scanner);
                            // The scan has read both pipelines and stays parked until the test
                            // releases it, like a refresh whose executor was shut down between
                            // the scan and the publication.
                            scanRead.countDown();
                            assertTrue(
                                    releaseScan.await(10, TimeUnit.SECONDS),
                                    "the test must release the parked scan");
                            return null;
                        })
                .when(iMap)
                .forEach(any(BiConsumer.class));

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (HazelcastMetricsSnapshotStateStore store =
                new HazelcastMetricsSnapshotStateStore(iMap)) {
            store.merge(snapshot(kept, 1));
            store.merge(snapshot(other, 1));
            assertStats(store, 2, 2);

            Future<?> refresh = executor.submit(store::refreshStats);
            assertTrue(
                    scanRead.await(10, TimeUnit.SECONDS),
                    "the refresh must read the map before close runs");
            Future<?> closed = executor.submit(store::close);
            // Release the parked scan only once close() has taken effect: it either returned
            // without waiting (the publication then lands after it), or it is parked on
            // refreshLock behind the in-flight refresh (the serialized order: the publication
            // completes first, the counters are cleared last).
            await().atMost(10, TimeUnit.SECONDS)
                    .until(() -> closed.isDone() || refreshLockOf(store).hasQueuedThreads());
            releaseScan.countDown();
            refresh.get(10, TimeUnit.SECONDS);
            closed.get(10, TimeUnit.SECONDS);

            // A publication that lands inside the shutdown window must not repopulate the
            // counters the close already cleared.
            assertStats(store, 0, 0);
            assertNull(scanMarkerField().get(store));
        } finally {
            releaseScan.countDown();
            executor.shutdownNow();
        }
    }

    private static Field scanMarkerField() throws Exception {
        Field field =
                HazelcastMetricsSnapshotStateStore.class.getDeclaredField(
                        "activeScanMutatedPipelines");
        field.setAccessible(true);
        return field;
    }

    private static ReentrantLock refreshLockOf(HazelcastMetricsSnapshotStateStore store)
            throws Exception {
        Field field = HazelcastMetricsSnapshotStateStore.class.getDeclaredField("refreshLock");
        field.setAccessible(true);
        return (ReentrantLock) field.get(store);
    }

    private static <T> T roundTrip(InternalSerializationService serializationService, T value) {
        return serializationService.toObject(serializationService.toData(value));
    }

    private static void runConcurrently(Runnable first, Runnable second) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        try {
            Future<?> firstFuture = submitConcurrent(executor, ready, first);
            Future<?> secondFuture = submitConcurrent(executor, ready, second);
            firstFuture.get(10, TimeUnit.SECONDS);
            secondFuture.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private static Future<?> submitConcurrent(
            ExecutorService executor, CountDownLatch ready, Runnable task) {
        return executor.submit(
                () -> {
                    ready.countDown();
                    assertTrue(ready.await(10, TimeUnit.SECONDS));
                    task.run();
                    return null;
                });
    }

    private static void applyMutation(
            HazelcastMetricsSnapshotStateStore store, TaskLocation target, Mutation mutation) {
        switch (mutation) {
            case MERGE:
                store.merge(snapshot(target, 100));
                break;
            case REMOVE_TASK:
                store.remove(target);
                break;
            case REMOVE_PIPELINE:
                store.removePipeline(target.getTaskGroupLocation().getPipelineLocation());
                break;
        }
    }

    private enum Mutation {
        MERGE,
        REMOVE_TASK,
        REMOVE_PIPELINE
    }

    private static void assertStats(
            HazelcastMetricsSnapshotStateStore store, int expectedSize, int expectedPipelines) {
        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            assertEquals(expectedSize, store.size());
                            assertEquals(expectedPipelines, store.activePartitionKeyCount());
                            assertEquals(expectedSize == 0, store.isEmpty());
                        });
    }

    private static Map<TaskLocation, SeaTunnelMetricsContext> snapshot(
            TaskLocation taskLocation, long value) {
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = new HashMap<>();
        snapshot.put(taskLocation, metricsContextWithCounterValue(value));
        return snapshot;
    }

    private static SeaTunnelMetricsContext metricsContextWithCounterValue(long value) {
        SeaTunnelMetricsContext metricsContext = new SeaTunnelMetricsContext();
        metricsContext.counter(METRIC_NAME).inc(value);
        return metricsContext;
    }

    private static void assertCounterValue(long expected, SeaTunnelMetricsContext metricsContext) {
        assertEquals(expected, metricsContext.counter(METRIC_NAME).getCount());
    }

    private static TaskLocation taskLocation(
            long jobId,
            int pipelineId,
            long taskGroupId,
            long taskInGroupIndex,
            int parallelismIndex) {
        return new TaskLocation(
                new TaskGroupLocation(jobId, pipelineId, taskGroupId),
                taskInGroupIndex,
                parallelismIndex);
    }
}
