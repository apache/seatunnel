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

package org.apache.seatunnel.engine.store.rocksdb;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.CheckpointStateKeys;
import org.apache.seatunnel.engine.store.CleanupStateStore;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.EngineStateStores;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;
import org.apache.seatunnel.engine.store.JobRegistration;
import org.apache.seatunnel.engine.store.JobRegistrationSnapshot;
import org.apache.seatunnel.engine.store.MemberStateStoreProvider;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RocksDbMemberStateStoresTest {
    private static final MemberEndpoint FIRST = new MemberEndpoint("master-a", 5801);
    private static final MemberEndpoint SUCCESSOR = new MemberEndpoint("master-b", 5801);
    private static final TaskGroupLocation GROUP = new TaskGroupLocation(41L, 3, 2L);
    private static final PipelineLocation PIPELINE = GROUP.getPipelineLocation();

    @TempDir Path directory;

    private EngineStateStores<String, String, TerminalState, String> open(MemberEndpoint member) {
        return MemberStateStoreProvider.load("rocksdb").open(context(member));
    }

    private MemberStateStoreProvider.Context<String, String, TerminalState, String> context(
            MemberEndpoint member) {
        return new MemberStateStoreProvider.Context<>(
                member,
                () -> member,
                () -> true,
                4,
                Map.of("rocksdb.control-state-path", directory.toString()),
                String.class,
                String.class,
                RetainedState.class,
                String.class,
                TerminalState::status,
                TerminalState::jobId);
    }

    @Test
    void recoversUnownedRegistrationsSlotsAndOriginalStateTimestampsOnTheNextCoordinator() {
        byte[] deployment = {9, 0, -1, 2};
        try (EngineStateStores<String, String, TerminalState, String> stores = open(FIRST)) {
            assertEquals("rocksdb", stores.backendIdentifier());
            stores.jobInfoStateStore().put(41L, new JobRegistrationSnapshot(101L, deployment));
            stores.jobInfoStateStore().put(42L, new JobRegistrationSnapshot(102L, new byte[] {0}));
            stores.jobStateStore().put(41L, JobStatus.RUNNING);
            stores.jobStateStore().put(GROUP, ExecutionState.RUNNING);
            stores.stateTimestampStateStore().set(PIPELINE, new Long[] {null, 123L, 456L});
            SlotAllocation slot =
                    SlotAllocation.create(
                            new MemberEndpoint("worker", 5802),
                            7,
                            new ResourceProfile(),
                            "allocation-1");
            slot.assign(41L);
            stores.slotProfileStateStore().put(PIPELINE, Map.of(GROUP, slot));
        }
        try (EngineStateStores<String, String, TerminalState, String> stores = open(SUCCESSOR)) {
            assertEquals(Set.of(41L, 42L), stores.jobInfoStateStore().keys());
            assertEquals(
                    List.of(41L),
                    stores.jobInfoStateStore().jobsForRecovery(Set.of(42L)).stream()
                            .map(Map.Entry::getKey)
                            .collect(Collectors.toList()));
            JobRegistration previous = stores.jobInfoStateStore().get(41L);
            assertEquals(101L, previous.getInitializationTimestamp());
            assertArrayEquals(deployment, previous.deploymentBytes());
            stores.jobInfoStateStore().put(41L, new JobRegistrationSnapshot(103L, deployment));
            assertFalse(stores.jobInfoStateStore().remove(41L, previous));
            assertTrue(stores.jobInfoStateStore().remove(41L, stores.jobInfoStateStore().get(41L)));
            assertEquals(JobStatus.RUNNING, stores.jobStateStore().get(41L));
            assertEquals(ExecutionState.RUNNING, stores.jobStateStore().get(GROUP));
            assertEquals(
                    ExecutionState.FINISHED,
                    stores.jobStateStore()
                            .compute(
                                    GROUP,
                                    (key, previousState) -> {
                                        assertEquals(ExecutionState.RUNNING, previousState);
                                        return ExecutionState.FINISHED;
                                    }));
            assertNull(stores.jobStateStore().compute(GROUP, (key, previousState) -> null));
            assertFalse(stores.jobStateStore().keys().contains(GROUP));
            assertArrayEquals(
                    new Long[] {null, 123L, 456L}, stores.stateTimestampStateStore().get(PIPELINE));
            SlotAllocation slot = stores.slotProfileStateStore().get(PIPELINE).get(GROUP);
            assertEquals(new MemberEndpoint("worker", 5802), slot.workerEndpoint());
            assertEquals(7, slot.getSlotID());
            assertEquals(41L, slot.getOwnerJobID());
            assertEquals("allocation-1", slot.getSequence());
        }
    }

    @Test
    void mergesConcurrentCheckpointUpdatesAndRestoresOnlyTheRequestedPipeline() throws Exception {
        TaskLocation first = new TaskLocation(GROUP, 0, 0);
        TaskLocation second = new TaskLocation(GROUP, 1, 0);
        try (EngineStateStores<String, String, TerminalState, String> stores = open(FIRST)) {
            CheckpointControlStore<TaskLocation, TaskGroupLocation> checkpoint =
                    stores.checkpointControlStore(41L, 3);
            assertNull(checkpoint.replaceStatus(CheckpointCoordinatorStatus.RUNNING));
            assertNull(checkpoint.getStatus());
            stores.jobStateStore()
                    .put(CheckpointStateKeys.status(41L, 3), CheckpointCoordinatorStatus.RUNNING);
            assertEquals(
                    CheckpointCoordinatorStatus.RUNNING,
                    checkpoint.replaceStatus(CheckpointCoordinatorStatus.SUSPEND));
            assertEquals(
                    CheckpointCoordinatorStatus.SUSPEND,
                    stores.jobStateStore().get(CheckpointStateKeys.status(41L, 3)));
            CounterStateStore<String> ids = stores.checkpointCounterStore();
            assertNull(ids.addAndGet("pipeline-3", 5));
            assertTrue(ids.initializeIfAbsent("pipeline-3", 30L));
            assertFalse(ids.initializeIfAbsent("pipeline-3", 0));
            assertNull(stores.errorHandlerCounterStore().get("pipeline-3"));
            stores.errorHandlerCounterStore().set("pipeline-3", 7L);
            ExecutorService pool = Executors.newFixedThreadPool(4);
            CountDownLatch start = new CountDownLatch(1);
            try {
                List<Future<?>> updates = new ArrayList<>();
                for (int i = 0; i < 20; i++) {
                    TaskLocation task = i % 2 == 0 ? first : second;
                    updates.add(
                            pool.submit(
                                    () -> {
                                        start.await();
                                        checkpoint.addReadyToCloseTasks(Set.of(task));
                                        return ids.incrementAndGet("pipeline-3");
                                    }));
                }
                start.countDown();
                for (Future<?> update : updates) {
                    update.get(10, TimeUnit.SECONDS);
                }
            } finally {
                pool.shutdownNow();
            }
            assertFalse(checkpoint.isTaskGroupFinished(GROUP));
            stores.jobStateStore().put(GROUP, ExecutionState.FINISHED);
            assertTrue(checkpoint.isTaskGroupFinished(GROUP));
        }
        try (EngineStateStores<String, String, TerminalState, String> stores = open(SUCCESSOR)) {
            CheckpointControlStore<TaskLocation, TaskGroupLocation> checkpoint =
                    stores.checkpointControlStore(41L, 3);
            assertEquals(Set.of(first, second), checkpoint.getReadyToCloseTasks());
            assertEquals(
                    Set.of(first, second),
                    stores.jobStateStore().get(CheckpointStateKeys.readyToClose(41L, 3)));
            assertTrue(stores.checkpointControlStore(41L, 4).getReadyToCloseTasks().isEmpty());
            assertTrue(checkpoint.isTaskGroupFinished(GROUP));
            assertEquals(CheckpointCoordinatorStatus.SUSPEND, checkpoint.getStatus());
            assertEquals(50L, stores.checkpointCounterStore().get("pipeline-3"));
            assertEquals(7L, stores.errorHandlerCounterStore().get("pipeline-3"));
            checkpoint.clearReadyToCloseTasks();
            assertNull(stores.jobStateStore().get(CheckpointStateKeys.readyToClose(41L, 3)));
        }
    }

    @Test
    void rejectsStaleCleanupAndPersistsReferenceCountsAcrossHandoff() {
        ConnectorJarIdentifier jar =
                ConnectorJarIdentifier.of(
                        new byte[] {0, 9},
                        ConnectorJarType.CONNECTOR_PLUGIN_JAR,
                        "example.jar",
                        "plugins");
        AtomicInteger installations = new AtomicInteger();
        try (EngineStateStores<String, String, TerminalState, String> stores = open(FIRST)) {
            CleanupStateStore<Long, String> jobs = stores.jobCleanupStateStore();
            assertNull(jobs.putIfAbsent(41L, "first"));
            assertEquals("first", jobs.putIfAbsent(41L, "second"));
            assertTrue(jobs.replace(41L, "first", "second"));
            assertFalse(jobs.remove(41L, "first"));
            stores.pipelineCleanupStateStore().put(PIPELINE, "first");
            ConnectorJarRefCountStore<ConnectorJarIdentifier> refs =
                    stores.connectorJarRefCountStore();
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            refs.retain(
                                    jar,
                                    () -> {
                                        throw new IllegalStateException("copy failed");
                                    }));
            assertFalse(refs.contains(jar));
            refs.retain(jar, installations::incrementAndGet);
            refs.retain(jar, installations::incrementAndGet);
            assertEquals(1, installations.get());
        }
        try (EngineStateStores<String, String, TerminalState, String> stores = open(SUCCESSOR)) {
            assertEquals("second", stores.jobCleanupStateStore().get(41L));
            assertTrue(stores.jobCleanupStateStore().remove(41L, "second"));
            CleanupStateStore<PipelineLocation, String> pipelines =
                    stores.pipelineCleanupStateStore();
            assertEquals("first", pipelines.get(PIPELINE));
            assertFalse(pipelines.replace(PIPELINE, "stale", "retry"));
            assertTrue(pipelines.replace(PIPELINE, "first", "retry"));
            ConnectorJarRefCountStore<ConnectorJarIdentifier> refs =
                    stores.connectorJarRefCountStore();
            assertEquals(2L, refs.totalReferences());
            refs.release(jar);
            refs.release(jar);
            refs.release(jar);
            assertEquals(0L, refs.totalReferences());
            assertTrue(refs.unusedKeys().contains(jar));
            assertTrue(refs.retainIfPresent(jar));
            refs.deleteIfUnused(jar, () -> fail("deleted a live archive"));
            refs.release(jar);
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            refs.deleteIfUnused(
                                    jar,
                                    () -> {
                                        throw new IllegalStateException("delete failed");
                                    }));
            assertTrue(refs.unusedKeys().contains(jar));
            refs.deleteIfUnused(jar, () -> {});
            assertFalse(refs.retainIfPresent(jar));
        }
    }

    @Test
    void countsTerminalRecordsByTheirJobIdAndKeepsPermanentHistoryAcrossReopen() {
        try (EngineStateStores<String, String, TerminalState, String> stores = open(FIRST)) {
            FinishedJobStateStore<TerminalState, JobStatus> history =
                    stores.finishedJobStateStore();
            history.putWithExpiry(41L, new RetainedState(80, JobStatus.FAILED), 0);
            history.putWithExpiry(80L, new RetainedState(41, JobStatus.FINISHED), 10);
            history.put(1L, new RetainedState(1, JobStatus.FINISHED));
            stores.finishedJobDAGInfoStore().computeIfAbsent(80L, id -> "graph");
            stores.finishedJobMetricsStore()
                    .put(
                            80L,
                            JobMetrics.of(
                                    Map.of(
                                            "read",
                                            List.of(Measurement.of("read", 72L, 10L, Map.of())))));
        }
        try (EngineStateStores<String, String, TerminalState, String> stores = open(SUCCESSOR)) {
            assertEquals(
                    Map.of(JobStatus.FAILED, 1L, JobStatus.FINISHED, 1L),
                    stores.finishedJobStateStore().countByStatus(Set.of(41L)));
            assertEquals(3, stores.finishedJobStateStore().values().size());
            assertEquals(
                    "graph",
                    stores.finishedJobDAGInfoStore()
                            .computeIfAbsent(80L, id -> fail("recomputed stored graph")));
            assertEquals(
                    72L,
                    stores.finishedJobMetricsStore()
                            .get(80L)
                            .getMetrics()
                            .get("read")
                            .get(0)
                            .value());
        }
    }

    @Test
    void serializesRestoreAgainstTheCleanerHoldingThePipelineLock() throws Exception {
        try (EngineStateStores<String, String, TerminalState, String> stores = open(FIRST)) {
            CleanupStateStore<PipelineLocation, String> cleanup =
                    stores.pipelineCleanupStateStore();
            cleanup.put(PIPELINE, "old attempt");
            ExecutorService pool = Executors.newSingleThreadExecutor();
            CountDownLatch entering = new CountDownLatch(1);
            CountDownLatch acquired = new CountDownLatch(1);
            try {
                Future<String> observed;
                cleanup.lock(PIPELINE);
                try {
                    observed =
                            pool.submit(
                                    () -> {
                                        entering.countDown();
                                        cleanup.lock(PIPELINE);
                                        try {
                                            acquired.countDown();
                                            return cleanup.get(PIPELINE);
                                        } finally {
                                            cleanup.unlock(PIPELINE);
                                        }
                                    });
                    assertTrue(entering.await(10, TimeUnit.SECONDS));
                    assertFalse(acquired.await(100, TimeUnit.MILLISECONDS));
                    assertTrue(cleanup.replace(PIPELINE, "old attempt", "restored attempt"));
                } finally {
                    cleanup.unlock(PIPELINE);
                }
                assertEquals("restored attempt", observed.get(10, TimeUnit.SECONDS));
            } finally {
                pool.shutdownNow();
            }
        }
    }

    @Test
    void retainsCheckpointSummariesAndOnlyTheLatestMetricsOfEachTask() {
        TaskLocation task = new TaskLocation(GROUP, 0, 0);
        TaskGroupLocation otherGroup = new TaskGroupLocation(41L, 4, 1L);
        TaskLocation other = new TaskLocation(otherGroup, 0, 0);
        try (EngineStateStores<String, String, TerminalState, String> stores = open(FIRST)) {
            SeaTunnelMetricsContext initial = new SeaTunnelMetricsContext();
            initial.counter("read").inc(3);
            SeaTunnelMetricsContext latest = new SeaTunnelMetricsContext();
            latest.counter("read").inc(11);
            stores.metricsSnapshotStore().merge(Map.of(task, initial, other, initial));
            stores.metricsSnapshotStore().put(task, latest);
            stores.checkpointOverviewStateStore()
                    .updateOverview(41L, 3, pipeline -> pipeline.getCounts().incrementCompleted());
        }
        try (EngineStateStores<String, String, TerminalState, String> stores = open(SUCCESSOR)) {
            assertEquals(1, stores.checkpointOverviewStateStore().getOverviewJobCount());
            assertEquals(
                    1,
                    stores.checkpointOverviewStateStore()
                            .get(41L)
                            .getPipelines()
                            .get(3)
                            .getCounts()
                            .getCompleted());
            assertEquals(11, stores.metricsSnapshotStore().get(task).counter("read").getCount());
            assertEquals(3, stores.metricsSnapshotStore().get(other).counter("read").getCount());
            stores.metricsSnapshotStore().removePipeline(PIPELINE);
            assertFalse(stores.metricsSnapshotStore().containsPipeline(PIPELINE));
            assertTrue(
                    stores.metricsSnapshotStore()
                            .containsPipeline(otherGroup.getPipelineLocation()));
            assertEquals(1, stores.metricsSnapshotStore().size());
        }
    }

    @Test
    void expiresAtTheOriginalDeadlineAfterHandoffAndOnlyNotifiesRegisteredListeners()
            throws Exception {
        AtomicLong now = new AtomicLong(1_000_000L);
        Clock clock = mock(Clock.class);
        when(clock.millis()).thenAnswer(ignored -> now.get());
        when(clock.instant()).thenAnswer(ignored -> Instant.ofEpochMilli(now.get()));
        when(clock.getZone()).thenReturn(ZoneOffset.UTC);
        MemberStateStoreProvider provider = new RocksDbMemberStateStoreProvider(clock);
        try (EngineStateStores<String, String, TerminalState, String> stores =
                provider.open(context(FIRST))) {
            FinishedJobStore<String> graphs = stores.finishedJobDAGInfoStore();
            graphs.putWithExpiry(1L, "expiring", 1);
            graphs.putWithExpiry(2L, "permanent", 0);
            graphs.putWithExpiry(3L, "removed explicitly", 1);
            graphs.putWithExpiry(4L, "expires later", 2);
            graphs.putWithExpiry(5L, "original", 1);
        }
        now.addAndGet(TimeUnit.SECONDS.toMillis(50));
        try (EngineStateStores<String, String, TerminalState, String> stores =
                provider.open(context(SUCCESSOR))) {
            FinishedJobStore<String> graphs = stores.finishedJobDAGInfoStore();
            BlockingQueue<Map.Entry<Long, String>> expired = new LinkedBlockingQueue<>();
            UUID listener =
                    graphs.addExpiryListener((id, graph) -> expired.add(Map.entry(id, graph)));
            assertEquals("expiring", graphs.get(1L));
            graphs.remove(3L);
            graphs.putWithExpiry(5L, "replacement", 2);
            now.addAndGet(TimeUnit.SECONDS.toMillis(11));
            assertNull(graphs.get(1L));
            assertEquals(Map.entry(1L, "expiring"), expired.poll(5, TimeUnit.SECONDS));
            assertEquals(
                    Set.of("permanent", "expires later", "replacement"),
                    Set.copyOf(graphs.values()));
            graphs.removeExpiryListener(listener);
            now.addAndGet(TimeUnit.MINUTES.toMillis(5));
            assertNull(graphs.get(4L));
            assertNull(graphs.get(5L));
            assertEquals("permanent", graphs.get(2L));
            assertEquals(1, graphs.size());
            assertNull(expired.poll(100, TimeUnit.MILLISECONDS));
        }
    }

    // Callers consume history through an interface, while the provider restores its concrete
    // record.
    private interface TerminalState {
        long jobId();

        JobStatus status();
    }

    private static final class RetainedState implements TerminalState {
        private final long jobId;
        private final JobStatus status;

        RetainedState(long jobId, JobStatus status) {
            this.jobId = jobId;
            this.status = status;
        }

        @Override
        public long jobId() {
            return jobId;
        }

        @Override
        public JobStatus status() {
            return status;
        }
    }
}
