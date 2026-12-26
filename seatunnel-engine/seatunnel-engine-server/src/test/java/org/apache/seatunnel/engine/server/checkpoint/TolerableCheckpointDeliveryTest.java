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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalEdge;
import org.apache.seatunnel.engine.core.dag.logical.LogicalVertex;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

import com.hazelcast.internal.serialization.Data;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;

/**
 * End-to-end Zeta engine tests verifying that when {@code checkpoint.tolerable-failed-checkpoints}
 * tolerates a checkpoint timeout after a {@link SinkAggregatedCommitter}-backed 2PC sink has
 * prepared a transaction, the prepared transaction is carried forward, committed in checkpoint-ID
 * order on the next successful checkpoint, and yields exact downstream rows across both crash
 * windows; and verifying that legacy direct {@link SinkCommitter} sinks fail fast when {@code
 * checkpoint.tolerable-failed-checkpoints > 0} with checkpointing enabled.
 */
@DisabledOnOs(OS.WINDOWS)
public class TolerableCheckpointDeliveryTest
        extends AbstractSeaTunnelServerTest<TolerableCheckpointDeliveryTest> {

    private static final Map<String, TestScenario> SCENARIOS = new ConcurrentHashMap<>();

    @Test
    void testToleratedCheckpointCarriesAggregatedCommitterTransactionsAcrossSuccessAndRestore()
            throws Exception {
        runAggregatedDeliveryScenario(false);
    }

    @Test
    void
            testAggregatedCommitterCrashAfterCheckpointPersistBeforeCommitRecoversCarriedForwardTransactions()
                    throws Exception {
        runAggregatedDeliveryScenario(true);
    }

    @Test
    void testDirectSinkCommitterRejectedWhenTolerableFailedCheckpointsEnabled() {
        String scenarioId = UUID.randomUUID().toString();
        long jobId = System.nanoTime();
        LogicalDag dag = buildLogicalDag(jobId, scenarioId, false, JobMode.STREAMING, 500L, 2);
        JobImmutableInformation info =
                new JobImmutableInformation(
                        jobId,
                        "tolerable-cp-direct-committer-rejected",
                        false,
                        nodeEngine.getSerializationService(),
                        dag,
                        Collections.emptyList(),
                        Collections.emptyList());
        Data data = nodeEngine.getSerializationService().toData(info);

        Throwable error =
                Assertions.assertThrows(
                        Throwable.class,
                        () -> server.getCoordinatorService().submitJob(jobId, data, false).join());
        Assertions.assertTrue(
                error.getMessage().contains("direct SinkCommitter")
                        && error.getMessage()
                                .contains(
                                        EnvCommonOptions.CHECKPOINT_TOLERABLE_FAILED_CHECKPOINTS
                                                .key()),
                "Expected clear direct SinkCommitter rejection message, got: "
                        + error.getMessage());
        Assertions.assertNull(
                server.getCoordinatorService().getJobMaster(jobId),
                "Rejected job must not remain registered in CoordinatorService");
    }

    @Test
    void testDirectSinkCommitterAllowedWhenTolerableZeroOrBatchCheckpointDisabled() {
        // 1. Streaming job with direct SinkCommitter and tolerable = 0 is accepted.
        long streamingJobId = System.nanoTime();
        String streamingScenarioId = UUID.randomUUID().toString();
        LogicalDag streamingDag =
                buildLogicalDag(
                        streamingJobId, streamingScenarioId, false, JobMode.STREAMING, 500L, 0);
        JobImmutableInformation streamingInfo =
                new JobImmutableInformation(
                        streamingJobId,
                        "tolerable-cp-direct-committer-zero",
                        false,
                        nodeEngine.getSerializationService(),
                        streamingDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        Data streamingData = nodeEngine.getSerializationService().toData(streamingInfo);
        server.getCoordinatorService().submitJob(streamingJobId, streamingData, false).join();
        server.getCoordinatorService().cancelJob(streamingJobId).join();
        await().atMost(15, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        server.getCoordinatorService()
                                                .getJobStatus(streamingJobId)));

        // 2. Batch job without checkpoint.interval has checkpoints disabled, so even positive
        //    tolerable-failed-checkpoints does not reject a direct SinkCommitter sink.
        long batchJobId = System.nanoTime();
        String batchScenarioId = UUID.randomUUID().toString();
        LogicalDag batchDag =
                buildLogicalDag(batchJobId, batchScenarioId, false, JobMode.BATCH, null, 2);
        JobImmutableInformation batchInfo =
                new JobImmutableInformation(
                        batchJobId,
                        "tolerable-cp-direct-committer-batch-no-cp",
                        false,
                        nodeEngine.getSerializationService(),
                        batchDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        Data batchData = nodeEngine.getSerializationService().toData(batchInfo);
        server.getCoordinatorService().submitJob(batchJobId, batchData, false).join();
        server.getCoordinatorService().cancelJob(batchJobId).join();
        await().atMost(15, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        server.getCoordinatorService().getJobStatus(batchJobId)));
    }

    private void runAggregatedDeliveryScenario(boolean failAfterC2PersistBeforeCommit)
            throws Exception {
        String scenarioId = UUID.randomUUID().toString();
        long jobId = System.nanoTime();
        TestScenario scenario =
                new TestScenario(
                        jobId,
                        server.getCheckpointService().getCheckpointStorage(),
                        failAfterC2PersistBeforeCommit);
        SCENARIOS.put(scenarioId, scenario);
        try {
            LogicalDag dag = buildLogicalDag(jobId, scenarioId, true, JobMode.STREAMING, 500L, 2);
            JobImmutableInformation info =
                    new JobImmutableInformation(
                            jobId,
                            "tolerable-cp-delivery-agg-" + failAfterC2PersistBeforeCommit,
                            false,
                            nodeEngine.getSerializationService(),
                            dag,
                            Collections.emptyList(),
                            Collections.emptyList());
            Data data = nodeEngine.getSerializationService().toData(info);
            server.getCoordinatorService().submitJob(jobId, data, false).join();

            // 1. Wait for subtask 0's 2PC sink to prepare and snapshot checkpoint 1 while subtask 1
            //    is parked inside snapshotState(1), then deterministically inject the tolerated
            //    checkpoint 1 expiration without racing a short wall-clock timeout.
            Assertions.assertTrue(
                    scenario.subtask0SnapshottedCp1.await(30, TimeUnit.SECONDS),
                    "Subtask 0 sink writer must prepare and snapshot checkpoint 1");
            Assertions.assertTrue(
                    scenario.subtask1BlockedAtCp1.await(30, TimeUnit.SECONDS),
                    "Subtask 1 source reader must block inside snapshotState(1)");

            JobMaster runningMaster = server.getCoordinatorService().getJobMaster(jobId);
            Assertions.assertNotNull(runningMaster);
            CheckpointCoordinator initialCoordinator =
                    runningMaster.getCheckpointManager().getCheckpointCoordinator(1);
            Assertions.assertTrue(
                    initialCoordinator.handleTolerableCheckpointError(
                            CheckpointType.CHECKPOINT_TYPE,
                            1L,
                            "Injected deterministic checkpoint 1 timeout",
                            null,
                            CheckpointCloseReason.CHECKPOINT_EXPIRED),
                    "Checkpoint 1 expiration must be tolerated");
            Assertions.assertEquals(
                    1,
                    initialCoordinator.getConsecutiveFailedCounter(),
                    "Tolerated checkpoint 1 failure must increment consecutive failure counter");
            Assertions.assertEquals(
                    JobStatus.RUNNING, server.getCoordinatorService().getJobStatus(jobId));

            // Nothing should be committed yet because checkpoint 1 failed and was tolerated.
            Assertions.assertTrue(
                    scenario.committedRows.isEmpty(),
                    "No rows may be committed before a checkpoint succeeds");

            // 2. Unblock subtask 1 and allow batch 2 rows so checkpoint 2 completes and persists
            //    both checkpoint 1 (carried forward) and checkpoint 2.
            scenario.allowBatch2.set(true);
            scenario.releaseSubtask1Cp1.countDown();

            Set<Integer> expectedBeforeBatch3 = expectedRows(1, 6, 101, 106);
            if (failAfterC2PersistBeforeCommit) {
                // The first commit callback for checkpoint 2 verifies checkpoint 2 is already
                // durably stored and throws before committing any row, triggering a full Zeta
                // pipeline restore from checkpoint 2.
                await().atMost(45, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> {
                                    Assertions.assertTrue(
                                            scenario.c2PersistedBeforeCommitFailure.get(),
                                            "Commit failure must occur strictly after checkpoint 2 persistence");
                                    JobMaster master =
                                            server.getCoordinatorService().getJobMaster(jobId);
                                    Assertions.assertTrue(
                                            master.getPhysicalPlan()
                                                            .getPipelineList()
                                                            .get(0)
                                                            .getPipelineRestoreNum()
                                                    >= 1,
                                            "Pipeline must restore from persisted checkpoint 2");
                                    Assertions.assertTrue(
                                            scenario.committedTxnIds.contains("subtask0-cp1"),
                                            "Carried-forward cp1 must be committed from restored state");
                                    Assertions.assertEquals(
                                            expectedBeforeBatch3,
                                            new HashSet<>(scenario.committedRows));
                                });
                Assertions.assertEquals(
                        expectedBeforeBatch3.size(),
                        scenario.committedRows.size(),
                        "Restored commit must deliver exact batch 1+2 rows without duplication");
                assertCheckpoint1CommittedBeforeCheckpoint2(scenario);

                // Emit batch 3 after restore and confirm exact total rows and zero source
                // re-emission of batch 1+2 rows.
                scenario.allowBatch3.set(true);
            } else {
                await().atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> {
                                    JobMaster master =
                                            server.getCoordinatorService().getJobMaster(jobId);
                                    CheckpointCoordinator coordinator =
                                            master.getCheckpointManager()
                                                    .getCheckpointCoordinator(1);
                                    Assertions.assertEquals(
                                            0,
                                            coordinator.getConsecutiveFailedCounter(),
                                            "Successful checkpoint must reset consecutive failure counter");
                                    Assertions.assertTrue(
                                            scenario.committedTxnIds.contains("subtask0-cp1"),
                                            "Prepared transaction from tolerated checkpoint 1 must be committed");
                                    Assertions.assertEquals(
                                            expectedBeforeBatch3,
                                            new HashSet<>(scenario.committedRows));
                                });
                Assertions.assertEquals(
                        expectedBeforeBatch3.size(),
                        scenario.committedRows.size(),
                        "No duplicate rows should be committed before restore");
                assertCheckpoint1CommittedBeforeCheckpoint2(scenario);

                // 3. Force a single pipeline failure after C2 commits so Zeta restores from C2,
                //    then emit batch 3 and verify exact downstream rows after restore.
                scenario.triggerRestoreFailure.set(true);
                scenario.allowBatch3.set(true);
            }

            Set<Integer> expectedAllRows = expectedRows(1, 9, 101, 109);
            await().atMost(45, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                JobMaster master =
                                        server.getCoordinatorService().getJobMaster(jobId);
                                Assertions.assertTrue(
                                        master.getPhysicalPlan()
                                                        .getPipelineList()
                                                        .get(0)
                                                        .getPipelineRestoreNum()
                                                >= 1,
                                        "Pipeline must have restored at least once");
                                Assertions.assertEquals(
                                        expectedAllRows, new HashSet<>(scenario.committedRows));
                            });
            Assertions.assertEquals(
                    expectedAllRows.size(),
                    scenario.committedRows.size(),
                    "Exact downstream rows without loss or duplication expected after restore: "
                            + scenario.committedRows);
            if (failAfterC2PersistBeforeCommit) {
                for (int row : expectedBeforeBatch3) {
                    Assertions.assertEquals(
                            1,
                            scenario.sourceEmitCounts.getOrDefault(row, new AtomicInteger(0)).get(),
                            "Row "
                                    + row
                                    + " must not be re-emitted by source after restoring from C2");
                }
            }

            server.getCoordinatorService().cancelJob(jobId).join();
            await().atMost(15, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED,
                                            server.getCoordinatorService().getJobStatus(jobId)));
        } finally {
            scenario.releaseSubtask1Cp1.countDown();
            SCENARIOS.remove(scenarioId);
        }
    }

    private static void assertCheckpoint1CommittedBeforeCheckpoint2(TestScenario scenario) {
        int cp1Idx = scenario.committedTxnIds.indexOf("subtask0-cp1");
        int cp2Idx = scenario.committedTxnIds.indexOf("subtask0-cp2");
        Assertions.assertTrue(cp1Idx >= 0, "subtask0-cp1 must be committed");
        if (cp2Idx >= 0) {
            Assertions.assertTrue(
                    cp1Idx < cp2Idx,
                    "Carried-forward cp1 must commit before cp2: " + scenario.committedTxnIds);
        }
    }

    private static Set<Integer> expectedRows(int start0, int end0, int start1, int end1) {
        Set<Integer> expected = new HashSet<>();
        for (int i = start0; i <= end0; i++) {
            expected.add(i);
        }
        for (int i = start1; i <= end1; i++) {
            expected.add(i);
        }
        return expected;
    }

    private LogicalDag buildLogicalDag(
            long jobId,
            String scenarioId,
            boolean useAggregatedCommitter,
            JobMode jobMode,
            Long checkpointIntervalMs,
            int tolerableFailedCheckpoints) {
        IdGenerator idGenerator = new IdGenerator();
        JobContext jobContext = new JobContext(jobId);
        jobContext.setJobMode(jobMode);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("tolerable-cp-delivery-" + jobId);
        jobConfig.setJobContext(jobContext);
        jobConfig.getEnvOptions().put(EnvCommonOptions.JOB_MODE.key(), jobMode);
        if (checkpointIntervalMs != null) {
            jobConfig
                    .getEnvOptions()
                    .put(EnvCommonOptions.CHECKPOINT_INTERVAL.key(), checkpointIntervalMs);
        }
        jobConfig.getEnvOptions().put(EnvCommonOptions.CHECKPOINT_TIMEOUT.key(), 30_000L);
        jobConfig
                .getEnvOptions()
                .put(
                        EnvCommonOptions.CHECKPOINT_TOLERABLE_FAILED_CHECKPOINTS.key(),
                        tolerableFailedCheckpoints);

        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("default", TablePath.DEFAULT),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "id", BasicType.INT_TYPE, 4L, false, null, null))
                                .build(),
                        new HashMap<>(),
                        Collections.emptyList(),
                        "test");

        TolerableTestSource source = new TolerableTestSource(scenarioId, catalogTable);
        source.setJobContext(jobContext);
        SourceAction<SeaTunnelRow, SubtaskOffsetSplit, EnumeratorState> sourceAction =
                new SourceAction<>(
                        idGenerator.getNextId(),
                        "tolerable-test-source",
                        source,
                        Collections.emptySet(),
                        Collections.emptySet());
        sourceAction.setParallelism(2);
        LogicalVertex sourceVertex = new LogicalVertex(sourceAction.getId(), sourceAction, 2);

        SeaTunnelSink<SeaTunnelRow, Integer, TxnCommitInfo, AggTxnCommitInfo> sink =
                useAggregatedCommitter
                        ? new AggregatedTwoPhaseTestSink(scenarioId, catalogTable)
                        : new CommitterTwoPhaseTestSink(scenarioId, catalogTable);
        sink.setJobContext(jobContext);
        SinkAction<SeaTunnelRow, Integer, TxnCommitInfo, AggTxnCommitInfo> sinkAction =
                new SinkAction<>(
                        idGenerator.getNextId(),
                        "tolerable-test-sink",
                        sink,
                        Collections.emptySet(),
                        Collections.emptySet());
        sinkAction.setParallelism(2);
        LogicalVertex sinkVertex = new LogicalVertex(sinkAction.getId(), sinkAction, 2);

        LogicalDag dag = new LogicalDag(jobConfig, idGenerator);
        dag.addLogicalVertex(sourceVertex);
        dag.addLogicalVertex(sinkVertex);
        dag.addEdge(new LogicalEdge(sourceVertex, sinkVertex));
        return dag;
    }

    private static final class TestScenario {
        final long jobId;
        final CheckpointStorage checkpointStorage;
        final boolean failAfterC2PersistBeforeCommit;
        final CountDownLatch subtask0SnapshottedCp1 = new CountDownLatch(1);
        final CountDownLatch subtask1BlockedAtCp1 = new CountDownLatch(1);
        final CountDownLatch releaseSubtask1Cp1 = new CountDownLatch(1);
        final AtomicBoolean allowBatch2 = new AtomicBoolean(false);
        final AtomicBoolean allowBatch3 = new AtomicBoolean(false);
        final AtomicBoolean triggerRestoreFailure = new AtomicBoolean(false);
        final AtomicBoolean restoreFailureInjected = new AtomicBoolean(false);
        final AtomicBoolean c2PersistedBeforeCommitFailure = new AtomicBoolean(false);
        final Map<Integer, AtomicInteger> sourceEmitCounts = new ConcurrentHashMap<>();
        final List<Integer> committedRows = new CopyOnWriteArrayList<>();
        final List<String> committedTxnIds = new CopyOnWriteArrayList<>();
        final Set<String> committedTxnIdSet = ConcurrentHashMap.newKeySet();

        TestScenario(
                long jobId,
                CheckpointStorage checkpointStorage,
                boolean failAfterC2PersistBeforeCommit) {
            this.jobId = jobId;
            this.checkpointStorage = checkpointStorage;
            this.failAfterC2PersistBeforeCommit = failAfterC2PersistBeforeCommit;
        }

        void commitTransaction(TxnCommitInfo txn) {
            if (committedTxnIdSet.add(txn.txnId)) {
                committedTxnIds.add(txn.txnId);
                committedRows.addAll(txn.rows);
            }
        }

        void maybeFailAfterC2PersistenceBeforeCommit(boolean shouldFailOnInitialAttempt)
                throws IOException {
            if (!failAfterC2PersistBeforeCommit || !shouldFailOnInitialAttempt) {
                return;
            }
            try {
                List<PipelineState> stored =
                        checkpointStorage.getCheckpointsByJobIdAndPipelineId(
                                String.valueOf(jobId), "1");
                boolean c2Persisted =
                        stored.stream().anyMatch(state -> state.getCheckpointId() >= 2L);
                if (c2Persisted) {
                    c2PersistedBeforeCommitFailure.set(true);
                    Assertions.assertTrue(
                            committedRows.isEmpty(),
                            "No rows may be committed before simulated post-persist failure");
                    throw new IOException(
                            "Simulated worker failure after checkpoint 2 persistence before commit");
                }
            } catch (IOException e) {
                throw e;
            } catch (Exception e) {
                throw new IOException("Failed to inspect checkpoint storage before commit", e);
            }
        }
    }

    private static final class SubtaskOffsetSplit implements SourceSplit {
        private static final long serialVersionUID = 1L;
        private final int subtaskId;
        private final int baseOffset;
        private int nextSeq;

        SubtaskOffsetSplit(int subtaskId, int baseOffset, int nextSeq) {
            this.subtaskId = subtaskId;
            this.baseOffset = baseOffset;
            this.nextSeq = nextSeq;
        }

        @Override
        public String splitId() {
            return "split-" + subtaskId;
        }
    }

    private static final class EnumeratorState implements Serializable {
        private static final long serialVersionUID = 1L;
        private final Set<Integer> assignedSubtasks;

        EnumeratorState(Set<Integer> assignedSubtasks) {
            this.assignedSubtasks = assignedSubtasks;
        }
    }

    private static final class TolerableTestSource
            implements SeaTunnelSource<SeaTunnelRow, SubtaskOffsetSplit, EnumeratorState> {
        private static final long serialVersionUID = 1L;
        private final String scenarioId;
        private final CatalogTable catalogTable;

        TolerableTestSource(String scenarioId, CatalogTable catalogTable) {
            this.scenarioId = scenarioId;
            this.catalogTable = catalogTable;
        }

        @Override
        public String getPluginName() {
            return "TolerableTestSource";
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.UNBOUNDED;
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.singletonList(catalogTable);
        }

        @Override
        public SourceReader<SeaTunnelRow, SubtaskOffsetSplit> createReader(
                SourceReader.Context readerContext) {
            return new TolerableTestSourceReader(scenarioId, readerContext);
        }

        @Override
        public SourceSplitEnumerator<SubtaskOffsetSplit, EnumeratorState> createEnumerator(
                SourceSplitEnumerator.Context<SubtaskOffsetSplit> enumeratorContext) {
            return new TolerableTestEnumerator(enumeratorContext, new HashSet<>());
        }

        @Override
        public SourceSplitEnumerator<SubtaskOffsetSplit, EnumeratorState> restoreEnumerator(
                SourceSplitEnumerator.Context<SubtaskOffsetSplit> enumeratorContext,
                EnumeratorState checkpointState) {
            return new TolerableTestEnumerator(
                    enumeratorContext, new HashSet<>(checkpointState.assignedSubtasks));
        }

        @Override
        public Serializer<SubtaskOffsetSplit> getSplitSerializer() {
            return new DefaultSerializer<>();
        }

        @Override
        public Serializer<EnumeratorState> getEnumeratorStateSerializer() {
            return new DefaultSerializer<>();
        }
    }

    private static final class TolerableTestEnumerator
            implements SourceSplitEnumerator<SubtaskOffsetSplit, EnumeratorState> {
        private final Context<SubtaskOffsetSplit> context;
        private final Set<Integer> assignedSubtasks;
        private final Set<Integer> registeredReaders = new HashSet<>();
        private final Map<Integer, List<SubtaskOffsetSplit>> restoredSplits = new HashMap<>();

        TolerableTestEnumerator(
                Context<SubtaskOffsetSplit> context, Set<Integer> assignedSubtasks) {
            this.context = context;
            this.assignedSubtasks = assignedSubtasks;
        }

        @Override
        public void open() {}

        @Override
        public void run() {}

        @Override
        public void close() {}

        @Override
        public synchronized void addSplitsBack(List<SubtaskOffsetSplit> splits, int subtaskId) {
            if (splits.isEmpty()) {
                return;
            }
            if (registeredReaders.contains(subtaskId)) {
                context.assignSplit(subtaskId, splits);
            } else {
                restoredSplits.computeIfAbsent(subtaskId, k -> new ArrayList<>()).addAll(splits);
            }
        }

        @Override
        public synchronized int currentUnassignedSplitSize() {
            return restoredSplits.values().stream().mapToInt(List::size).sum();
        }

        @Override
        public void handleSplitRequest(int subtaskId) {}

        @Override
        public synchronized void registerReader(int subtaskId) {
            registeredReaders.add(subtaskId);
            List<SubtaskOffsetSplit> pending = restoredSplits.remove(subtaskId);
            if (pending != null && !pending.isEmpty()) {
                context.assignSplit(subtaskId, pending);
            } else if (assignedSubtasks.add(subtaskId)) {
                int baseOffset = subtaskId == 0 ? 1 : 101;
                context.assignSplit(subtaskId, new SubtaskOffsetSplit(subtaskId, baseOffset, 0));
            }
        }

        @Override
        public EnumeratorState snapshotState(long checkpointId) {
            return new EnumeratorState(new HashSet<>(assignedSubtasks));
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
    }

    private static final class TolerableTestSourceReader
            implements SourceReader<SeaTunnelRow, SubtaskOffsetSplit> {
        private final String scenarioId;
        private final Context context;
        private volatile SubtaskOffsetSplit split;

        TolerableTestSourceReader(String scenarioId, Context context) {
            this.scenarioId = scenarioId;
            this.context = context;
        }

        @Override
        public void open() {}

        @Override
        public void close() {}

        @Override
        public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
            TestScenario scenario = SCENARIOS.get(scenarioId);
            if (scenario == null) {
                Thread.sleep(20);
                return;
            }
            if (context.getIndexOfSubtask() == 0
                    && scenario.triggerRestoreFailure.get()
                    && scenario.restoreFailureInjected.compareAndSet(false, true)) {
                throw new RuntimeException("Simulated failure to trigger checkpoint restore");
            }
            SubtaskOffsetSplit current = this.split;
            if (current == null) {
                Thread.sleep(20);
                return;
            }
            int targetSeq = 3;
            if (scenario.allowBatch2.get()) {
                targetSeq = 6;
            }
            if (scenario.allowBatch3.get()
                    && (scenario.restoreFailureInjected.get()
                            || scenario.c2PersistedBeforeCommitFailure.get())) {
                targetSeq = 9;
            }
            synchronized (output.getCheckpointLock()) {
                if (current.nextSeq < targetSeq) {
                    while (current.nextSeq < targetSeq) {
                        int rowValue = current.baseOffset + current.nextSeq;
                        scenario.sourceEmitCounts
                                .computeIfAbsent(rowValue, k -> new AtomicInteger(0))
                                .incrementAndGet();
                        output.collect(new SeaTunnelRow(new Object[] {rowValue}));
                        current.nextSeq++;
                    }
                    return;
                }
            }
            Thread.sleep(20);
        }

        @Override
        public List<SubtaskOffsetSplit> snapshotState(long checkpointId) throws Exception {
            TestScenario scenario = SCENARIOS.get(scenarioId);
            if (scenario != null && context.getIndexOfSubtask() == 1 && checkpointId == 1L) {
                // Park subtask 1 inside snapshotState(1) until the test deterministically injects
                // the tolerated checkpoint 1 failure and releases subtask 1 for checkpoint 2.
                scenario.subtask1BlockedAtCp1.countDown();
                scenario.releaseSubtask1Cp1.await(30, TimeUnit.SECONDS);
            }
            SubtaskOffsetSplit current = this.split;
            if (current == null) {
                return Collections.emptyList();
            }
            return Collections.singletonList(
                    new SubtaskOffsetSplit(current.subtaskId, current.baseOffset, current.nextSeq));
        }

        @Override
        public void addSplits(List<SubtaskOffsetSplit> splits) {
            if (!splits.isEmpty()) {
                this.split = splits.get(0);
            }
        }

        @Override
        public void handleNoMoreSplits() {}

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
    }

    private static final class TxnCommitInfo implements Serializable {
        private static final long serialVersionUID = 1L;
        final String txnId;
        final int subtaskId;
        final long checkpointId;
        final List<Integer> rows;

        TxnCommitInfo(String txnId, int subtaskId, long checkpointId, List<Integer> rows) {
            this.txnId = txnId;
            this.subtaskId = subtaskId;
            this.checkpointId = checkpointId;
            this.rows = rows;
        }
    }

    private static final class AggTxnCommitInfo implements Serializable {
        private static final long serialVersionUID = 1L;
        final List<TxnCommitInfo> txns;

        AggTxnCommitInfo(List<TxnCommitInfo> txns) {
            this.txns = txns;
        }
    }

    private static final class TwoPhaseTestWriter
            implements SinkWriter<SeaTunnelRow, TxnCommitInfo, Integer> {
        private final String scenarioId;
        private final int subtaskId;
        private final List<Integer> bufferedRows = new ArrayList<>();
        private boolean preparedCp1;

        TwoPhaseTestWriter(String scenarioId, int subtaskId) {
            this.scenarioId = scenarioId;
            this.subtaskId = subtaskId;
        }

        @Override
        public void write(SeaTunnelRow element) {
            bufferedRows.add((Integer) element.getField(0));
        }

        @Override
        public Optional<TxnCommitInfo> prepareCommit() {
            return Optional.empty();
        }

        @Override
        public Optional<TxnCommitInfo> prepareCommit(long checkpointId) {
            if (bufferedRows.isEmpty()) {
                return Optional.empty();
            }
            List<Integer> batch = new ArrayList<>(bufferedRows);
            bufferedRows.clear();
            String txnId = "subtask" + subtaskId + "-cp" + checkpointId;
            if (subtaskId == 0 && checkpointId == 1L) {
                preparedCp1 = true;
            }
            return Optional.of(new TxnCommitInfo(txnId, subtaskId, checkpointId, batch));
        }

        @Override
        public List<Integer> snapshotState(long checkpointId) {
            if (subtaskId == 0 && checkpointId == 1L && preparedCp1) {
                TestScenario scenario = SCENARIOS.get(scenarioId);
                if (scenario != null) {
                    // Signaled after SinkFlowLifeCycle has recorded prepareCommit(1) in
                    // pendingCommitInfos so the tolerated failure injection cannot race it.
                    scenario.subtask0SnapshottedCp1.countDown();
                }
            }
            return Collections.singletonList((int) checkpointId);
        }

        @Override
        public void abortPrepare() {
            bufferedRows.clear();
        }

        @Override
        public void close() {}
    }

    private static final class CommitterTwoPhaseTestSink
            implements SeaTunnelSink<SeaTunnelRow, Integer, TxnCommitInfo, AggTxnCommitInfo> {
        private static final long serialVersionUID = 1L;
        private final String scenarioId;
        private final CatalogTable catalogTable;

        CommitterTwoPhaseTestSink(String scenarioId, CatalogTable catalogTable) {
            this.scenarioId = scenarioId;
            this.catalogTable = catalogTable;
        }

        @Override
        public String getPluginName() {
            return "CommitterTwoPhaseTestSink";
        }

        @Override
        public Optional<CatalogTable> getWriteCatalogTable() {
            return Optional.of(catalogTable);
        }

        @Override
        public SinkWriter<SeaTunnelRow, TxnCommitInfo, Integer> createWriter(
                SinkWriter.Context context) {
            return new TwoPhaseTestWriter(scenarioId, context.getIndexOfSubtask());
        }

        @Override
        public SinkWriter<SeaTunnelRow, TxnCommitInfo, Integer> restoreWriter(
                SinkWriter.Context context, List<Integer> states) {
            return new TwoPhaseTestWriter(scenarioId, context.getIndexOfSubtask());
        }

        @Override
        public Optional<Serializer<Integer>> getWriterStateSerializer() {
            return Optional.of(new DefaultSerializer<>());
        }

        @Override
        public Optional<Serializer<TxnCommitInfo>> getCommitInfoSerializer() {
            return Optional.of(new DefaultSerializer<>());
        }

        @Override
        public Optional<SinkCommitter<TxnCommitInfo>> createCommitter() {
            return Optional.of(
                    new SinkCommitter<TxnCommitInfo>() {
                        @Override
                        public List<TxnCommitInfo> commit(List<TxnCommitInfo> commitInfos) {
                            return Collections.emptyList();
                        }

                        @Override
                        public void abort(List<TxnCommitInfo> commitInfos) {}
                    });
        }
    }

    private static final class AggregatedTwoPhaseTestSink
            implements SeaTunnelSink<SeaTunnelRow, Integer, TxnCommitInfo, AggTxnCommitInfo> {
        private static final long serialVersionUID = 1L;
        private final String scenarioId;
        private final CatalogTable catalogTable;

        AggregatedTwoPhaseTestSink(String scenarioId, CatalogTable catalogTable) {
            this.scenarioId = scenarioId;
            this.catalogTable = catalogTable;
        }

        @Override
        public String getPluginName() {
            return "AggregatedTwoPhaseTestSink";
        }

        @Override
        public Optional<CatalogTable> getWriteCatalogTable() {
            return Optional.of(catalogTable);
        }

        @Override
        public SinkWriter<SeaTunnelRow, TxnCommitInfo, Integer> createWriter(
                SinkWriter.Context context) {
            return new TwoPhaseTestWriter(scenarioId, context.getIndexOfSubtask());
        }

        @Override
        public SinkWriter<SeaTunnelRow, TxnCommitInfo, Integer> restoreWriter(
                SinkWriter.Context context, List<Integer> states) {
            return new TwoPhaseTestWriter(scenarioId, context.getIndexOfSubtask());
        }

        @Override
        public Optional<Serializer<Integer>> getWriterStateSerializer() {
            return Optional.of(new DefaultSerializer<>());
        }

        @Override
        public Optional<Serializer<TxnCommitInfo>> getCommitInfoSerializer() {
            return Optional.of(new DefaultSerializer<>());
        }

        @Override
        public Optional<Serializer<AggTxnCommitInfo>> getAggregatedCommitInfoSerializer() {
            return Optional.of(new DefaultSerializer<>());
        }

        @Override
        public Optional<SinkAggregatedCommitter<TxnCommitInfo, AggTxnCommitInfo>>
                createAggregatedCommitter() {
            return Optional.of(
                    new SinkAggregatedCommitter<TxnCommitInfo, AggTxnCommitInfo>() {
                        private static final long serialVersionUID = 1L;

                        @Override
                        public List<AggTxnCommitInfo> commit(
                                List<AggTxnCommitInfo> aggregatedCommitInfo) throws IOException {
                            TestScenario scenario = SCENARIOS.get(scenarioId);
                            if (scenario != null) {
                                scenario.maybeFailAfterC2PersistenceBeforeCommit(
                                        !scenario.c2PersistedBeforeCommitFailure.get());
                                for (AggTxnCommitInfo agg : aggregatedCommitInfo) {
                                    for (TxnCommitInfo txn : agg.txns) {
                                        scenario.commitTransaction(txn);
                                    }
                                }
                            }
                            return Collections.emptyList();
                        }

                        @Override
                        public List<AggTxnCommitInfo> restoreCommit(
                                List<AggTxnCommitInfo> aggregatedCommitInfo) throws IOException {
                            TestScenario scenario = SCENARIOS.get(scenarioId);
                            if (scenario != null) {
                                for (AggTxnCommitInfo agg : aggregatedCommitInfo) {
                                    for (TxnCommitInfo txn : agg.txns) {
                                        scenario.commitTransaction(txn);
                                    }
                                }
                            }
                            return Collections.emptyList();
                        }

                        @Override
                        public AggTxnCommitInfo combine(List<TxnCommitInfo> commitInfos) {
                            return new AggTxnCommitInfo(new ArrayList<>(commitInfos));
                        }

                        @Override
                        public void abort(List<AggTxnCommitInfo> aggregatedCommitInfo) {}

                        @Override
                        public void close() throws IOException {}
                    });
        }
    }
}
