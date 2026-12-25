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
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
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

import static org.awaitility.Awaitility.await;

/**
 * End-to-end Zeta engine tests verifying that when {@code checkpoint.tolerable-failed-checkpoints}
 * tolerates a checkpoint timeout after a 2PC sink has already prepared a transaction, the prepared
 * transaction is carried forward, committed in checkpoint-ID order on the next successful
 * checkpoint, and yields exact downstream rows after a subsequent pipeline restore.
 */
@DisabledOnOs(OS.WINDOWS)
public class TolerableCheckpointDeliveryTest
        extends AbstractSeaTunnelServerTest<TolerableCheckpointDeliveryTest> {

    private static final Map<String, TestScenario> SCENARIOS = new ConcurrentHashMap<>();

    @Test
    void testToleratedCheckpointCarriesPreparedSinkCommitterTransactionsAcrossSuccessAndRestore()
            throws Exception {
        runDeliveryScenario(false);
    }

    @Test
    void testToleratedCheckpointCarriesAggregatedCommitterTransactionsAcrossSuccessAndRestore()
            throws Exception {
        runDeliveryScenario(true);
    }

    private void runDeliveryScenario(boolean useAggregatedCommitter) throws Exception {
        String scenarioId = UUID.randomUUID().toString();
        TestScenario scenario = new TestScenario();
        SCENARIOS.put(scenarioId, scenario);
        long jobId = System.nanoTime();
        try {
            LogicalDag dag = buildLogicalDag(jobId, scenarioId, useAggregatedCommitter);
            JobImmutableInformation info =
                    new JobImmutableInformation(
                            jobId,
                            "tolerable-cp-delivery-" + useAggregatedCommitter,
                            false,
                            nodeEngine.getSerializationService(),
                            dag,
                            Collections.emptyList(),
                            Collections.emptyList());
            Data data = nodeEngine.getSerializationService().toData(info);
            server.getCoordinatorService().submitJob(jobId, data, false).join();

            // 1. Wait for subtask 0's 2PC sink writer to prepare checkpoint 1 while subtask 1 holds
            //    its checkpoint-1 snapshot so checkpoint 1 times out after sink preparation.
            Assertions.assertTrue(
                    scenario.subtask0PreparedCp1.await(30, TimeUnit.SECONDS),
                    "Subtask 0 sink writer must prepare checkpoint 1 before timeout");

            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                JobMaster master =
                                        server.getCoordinatorService().getJobMaster(jobId);
                                Assertions.assertNotNull(master);
                                CheckpointCoordinator coordinator =
                                        master.getCheckpointManager().getCheckpointCoordinator(1);
                                Assertions.assertTrue(
                                        coordinator.getConsecutiveFailedCounter() >= 1,
                                        "Checkpoint 1 timeout must be recorded as a tolerated failure");
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        server.getCoordinatorService().getJobStatus(jobId));
                            });

            // Nothing should be committed yet because checkpoint 1 timed out.
            Assertions.assertTrue(
                    scenario.committedRows.isEmpty(),
                    "No rows may be committed before a checkpoint succeeds");

            // 2. Unblock subtask 1 and allow batch 2 rows so checkpoint 2 completes and commits
            //    both checkpoint 1 (carried forward) and checkpoint 2.
            scenario.allowBatch2.set(true);
            scenario.releaseSubtask1Cp1.countDown();

            Set<Integer> expectedBeforeRestore = expectedRows(1, 6, 101, 106);
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                JobMaster master =
                                        server.getCoordinatorService().getJobMaster(jobId);
                                CheckpointCoordinator coordinator =
                                        master.getCheckpointManager().getCheckpointCoordinator(1);
                                Assertions.assertEquals(
                                        0,
                                        coordinator.getConsecutiveFailedCounter(),
                                        "Successful checkpoint must reset consecutive failure counter");
                                Assertions.assertTrue(
                                        scenario.committedTxnIds.contains("subtask0-cp1"),
                                        "Prepared transaction from tolerated checkpoint 1 must be committed");
                                Assertions.assertEquals(
                                        expectedBeforeRestore,
                                        new HashSet<>(scenario.committedRows));
                            });
            Assertions.assertEquals(
                    expectedBeforeRestore.size(),
                    scenario.committedRows.size(),
                    "No duplicate rows should be committed before restore");

            // Verify subtask 0's checkpoint 1 transaction was committed strictly before any later
            // checkpoint transaction from subtask 0.
            int cp1Idx = scenario.committedTxnIds.indexOf("subtask0-cp1");
            int cp2Idx = scenario.committedTxnIds.indexOf("subtask0-cp2");
            Assertions.assertTrue(cp1Idx >= 0, "subtask0-cp1 must be committed");
            if (cp2Idx >= 0) {
                Assertions.assertTrue(
                        cp1Idx < cp2Idx,
                        "Carried-forward cp1 must commit before cp2: " + scenario.committedTxnIds);
            }

            // 3. Force a single pipeline failure so Zeta restores from the completed checkpoint,
            //    then emit batch 3 and verify exact downstream rows after restore.
            scenario.triggerRestoreFailure.set(true);
            scenario.allowBatch3.set(true);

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
            long jobId, String scenarioId, boolean useAggregatedCommitter) {
        IdGenerator idGenerator = new IdGenerator();
        JobContext jobContext = new JobContext(jobId);
        jobContext.setJobMode(JobMode.STREAMING);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("tolerable-cp-delivery-" + jobId);
        jobConfig.setJobContext(jobContext);
        jobConfig.getEnvOptions().put(EnvCommonOptions.JOB_MODE.key(), JobMode.STREAMING);
        jobConfig.getEnvOptions().put(EnvCommonOptions.CHECKPOINT_INTERVAL.key(), 500L);
        jobConfig.getEnvOptions().put(EnvCommonOptions.CHECKPOINT_TIMEOUT.key(), 900L);
        jobConfig
                .getEnvOptions()
                .put(EnvCommonOptions.CHECKPOINT_TOLERABLE_FAILED_CHECKPOINTS.key(), 2);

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
        final CountDownLatch subtask0PreparedCp1 = new CountDownLatch(1);
        final CountDownLatch releaseSubtask1Cp1 = new CountDownLatch(1);
        final AtomicBoolean allowBatch2 = new AtomicBoolean(false);
        final AtomicBoolean allowBatch3 = new AtomicBoolean(false);
        final AtomicBoolean triggerRestoreFailure = new AtomicBoolean(false);
        final AtomicBoolean restoreFailureInjected = new AtomicBoolean(false);
        final List<Integer> committedRows = new CopyOnWriteArrayList<>();
        final List<String> committedTxnIds = new CopyOnWriteArrayList<>();
        final Set<String> committedTxnIdSet = ConcurrentHashMap.newKeySet();

        void commitTransaction(TxnCommitInfo txn) {
            if (committedTxnIdSet.add(txn.txnId)) {
                committedTxnIds.add(txn.txnId);
                committedRows.addAll(txn.rows);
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
            if (scenario.allowBatch3.get() && scenario.restoreFailureInjected.get()) {
                targetSeq = 9;
            }
            synchronized (output.getCheckpointLock()) {
                if (current.nextSeq < targetSeq) {
                    while (current.nextSeq < targetSeq) {
                        int rowValue = current.baseOffset + current.nextSeq;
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
                // Hold subtask 1 past checkpoint 1 timeout only after subtask 0's sink prepared
                // cp1.
                scenario.subtask0PreparedCp1.await(30, TimeUnit.SECONDS);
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
                TestScenario scenario = SCENARIOS.get(scenarioId);
                if (scenario != null) {
                    scenario.subtask0PreparedCp1.countDown();
                }
            }
            return Optional.of(new TxnCommitInfo(txnId, subtaskId, checkpointId, batch));
        }

        @Override
        public List<Integer> snapshotState(long checkpointId) {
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
                            TestScenario scenario = SCENARIOS.get(scenarioId);
                            if (scenario != null) {
                                for (TxnCommitInfo info : commitInfos) {
                                    scenario.commitTransaction(info);
                                }
                            }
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
                                List<AggTxnCommitInfo> aggregatedCommitInfo) {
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
