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
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.DataSaveMode;
import org.apache.seatunnel.api.sink.SchemaSaveMode;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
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
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.local.sink.LocalFileSink;
import org.apache.seatunnel.connectors.seatunnel.file.sink.commit.FileAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.file.sink.commit.FileCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.file.sink.state.FileSinkState;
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
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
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
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;

/**
 * Real-connector Zeta engine tests using {@link LocalFileSink} ({@code BaseFileSinkWriter} + {@code
 * FileSinkAggregatedCommitter}) against local disk to verify exact downstream output under
 * tolerated checkpoint failures for:
 *
 * <ol>
 *   <li>partial-writer barrier drops (writer 0 prepares C1 while writer 1 drops barrier 1, then C2
 *       commits both and subsequent restore + C3 preserves exact rows), and
 *   <li>crash after C2 persistence before commit notification (verifying coordinator-first restore
 *       replays carried-forward C1 + C2 staged files via {@code FileSinkAggregatedCommitter} before
 *       {@code BaseFileSinkWriter} cleans abandoned staging directories).
 * </ol>
 */
@DisabledOnOs(OS.WINDOWS)
public class TolerableCheckpointLocalFileDeliveryTest
        extends AbstractSeaTunnelServerTest<TolerableCheckpointLocalFileDeliveryTest> {

    private static final Map<String, LocalFileScenario> SCENARIOS = new ConcurrentHashMap<>();

    @Test
    void testLocalFilePartialWriterDroppedBarrierPreservesExactRowsAcrossSuccessAndRestore(
            @TempDir Path tempDir) throws Exception {
        runLocalFileDroppedBarrierScenario(tempDir, false);
    }

    @Test
    void testLocalFilePartialWriterCrashAfterC2PersistBeforeNotificationRecoversExactRows(
            @TempDir Path tempDir) throws Exception {
        runLocalFileDroppedBarrierScenario(tempDir, true);
    }

    @SuppressWarnings("unchecked")
    private void runLocalFileDroppedBarrierScenario(
            Path tempDir, boolean failAfterC2PersistBeforeCommit) throws Exception {
        Path outputDir = tempDir.resolve("output");
        Path tmpDir = tempDir.resolve("tmp");
        Files.createDirectories(outputDir);
        Files.createDirectories(tmpDir);

        String scenarioId = UUID.randomUUID().toString();
        long jobId = System.nanoTime();
        LocalFileScenario scenario =
                new LocalFileScenario(
                        jobId,
                        outputDir,
                        server.getCheckpointService().getCheckpointStorage(),
                        failAfterC2PersistBeforeCommit);
        SCENARIOS.put(scenarioId, scenario);
        try {
            LogicalDag dag =
                    buildLocalFileLogicalDag(jobId, scenarioId, outputDir, tmpDir, 500L, 2);
            JobImmutableInformation info =
                    new JobImmutableInformation(
                            jobId,
                            "tolerable-cp-localfile-" + failAfterC2PersistBeforeCommit,
                            false,
                            nodeEngine.getSerializationService(),
                            dag,
                            Collections.emptyList(),
                            Collections.emptyList());
            Data data = nodeEngine.getSerializationService().toData(info);
            server.getCoordinatorService().submitJob(jobId, data, false).join();

            Set<Integer> expectedBatch1 = expectedRows(1, 3, 101, 103);
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            scenario.writtenRows.containsAll(expectedBatch1),
                                            "Both LocalFile writers must receive batch 1 rows"));
            Assertions.assertTrue(
                    scenario.enumeratorAtCp1.await(30, TimeUnit.SECONDS),
                    "Enumerator must reach C1 snapshotState before barrier fan-out");

            JobMaster runningMaster = server.getCoordinatorService().getJobMaster(jobId);
            Assertions.assertNotNull(runningMaster);
            CheckpointCoordinator initialCoordinator =
                    runningMaster.getCheckpointManager().getCheckpointCoordinator(1);
            SourceSplitEnumeratorTask<?> enumeratorTask =
                    findCoordinatorTask(jobId, SourceSplitEnumeratorTask.class);
            SinkAggregatedCommitterTask<?, ?> committerTask =
                    findCoordinatorTask(jobId, SinkAggregatedCommitterTask.class);
            Assertions.assertNotNull(enumeratorTask);
            Assertions.assertNotNull(committerTask);

            Field mappingField =
                    SourceSplitEnumeratorTask.class.getDeclaredField("taskMemberMapping");
            mappingField.setAccessible(true);
            Map<TaskLocation, Address> taskMemberMapping =
                    (Map<TaskLocation, Address>) mappingField.get(enumeratorTask);
            TaskLocation subtask1Location = enumeratorTask.getTaskMemberLocationByIndex(1);
            Address subtask1Address = taskMemberMapping.remove(subtask1Location);
            Assertions.assertNotNull(subtask1Address);
            try {
                // 1. Release C1 fan-out with subtask 1 absent so only subtask 0 prepares a real
                //    LocalFile staging transaction for C1 and sends FileCommitInfo to the
                //    aggregated committer, where it remains uncombined in commitInfoCache.
                scenario.releaseEnumeratorCp1.countDown();

                Assertions.assertTrue(
                        scenario.subtask0SnapshottedCp1.await(30, TimeUnit.SECONDS),
                        "Subtask 0 LocalFile writer must prepare and snapshot checkpoint 1");
                Field commitInfoCacheField =
                        SinkAggregatedCommitterTask.class.getDeclaredField("commitInfoCache");
                commitInfoCacheField.setAccessible(true);
                Field checkpointCommitInfoMapField =
                        SinkAggregatedCommitterTask.class.getDeclaredField(
                                "checkpointCommitInfoMap");
                checkpointCommitInfoMapField.setAccessible(true);
                await().atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> {
                                    ConcurrentMap<Long, List<?>> commitInfoCache =
                                            (ConcurrentMap<Long, List<?>>)
                                                    commitInfoCacheField.get(committerTask);
                                    ConcurrentMap<Long, List<?>> checkpointCommitInfoMap =
                                            (ConcurrentMap<Long, List<?>>)
                                                    checkpointCommitInfoMapField.get(committerTask);
                                    Assertions.assertTrue(
                                            commitInfoCache.containsKey(1L)
                                                    && !commitInfoCache.get(1L).isEmpty(),
                                            "Partial C1 FileCommitInfo from writer 0 must sit in commitInfoCache");
                                    Assertions.assertFalse(
                                            checkpointCommitInfoMap.containsKey(1L),
                                            "C1 must not be combined while writer 1 dropped barrier 1");
                                });
            } finally {
                taskMemberMapping.put(subtask1Location, subtask1Address);
                scenario.releaseEnumeratorCp1.countDown();
            }

            // 2. Tolerate C1 expiration; job stays RUNNING and no files are committed yet.
            Assertions.assertTrue(
                    initialCoordinator.handleTolerableCheckpointError(
                            CheckpointType.CHECKPOINT_TYPE,
                            1L,
                            "Injected C1 timeout after dropped barrier on subtask 1",
                            null,
                            CheckpointCloseReason.CHECKPOINT_EXPIRED),
                    "Checkpoint 1 timeout must be tolerated");
            Assertions.assertEquals(1, initialCoordinator.getConsecutiveFailedCounter());
            Assertions.assertEquals(
                    JobStatus.RUNNING, server.getCoordinatorService().getJobStatus(jobId));
            Assertions.assertTrue(
                    readCommittedRowIds(outputDir).isEmpty(),
                    "Target LocalFile output directory must contain no committed rows before C2");

            // 3. Emit batch 2 so C2 runs across both writers, persists carried-forward C1 + C2
            //    FileAggregatedCommitInfo batches, and either commits directly or crashes right
            //    after C2 persistence before any file is moved into outputDir.
            Set<Integer> expectedBeforeBatch3 = expectedRows(1, 6, 101, 106);
            scenario.allowBatch2.set(true);

            if (failAfterC2PersistBeforeCommit) {
                await().atMost(45, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> {
                                    Assertions.assertTrue(
                                            scenario.c2PersistedBeforeCommitFailure.get(),
                                            "Commit crash must occur strictly after C2 persistence");
                                    Assertions.assertTrue(
                                            scenario.restoreCommitInvoked.get(),
                                            "Restored FileSinkAggregatedCommitter must execute restoreCommit");
                                    JobMaster master =
                                            server.getCoordinatorService().getJobMaster(jobId);
                                    Assertions.assertTrue(
                                            master.getPhysicalPlan()
                                                            .getPipelineList()
                                                            .get(0)
                                                            .getPipelineRestoreNum()
                                                    >= 1,
                                            "Pipeline must restore from persisted checkpoint 2");
                                    List<Integer> committed = readCommittedRowIds(outputDir);
                                    Assertions.assertEquals(
                                            expectedBeforeBatch3, new HashSet<>(committed));
                                    Assertions.assertEquals(
                                            expectedBeforeBatch3.size(),
                                            committed.size(),
                                            "Restored LocalFile commit must deliver exact batch 1+2 rows without loss or duplication: "
                                                    + committed);
                                });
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
                                            0, coordinator.getConsecutiveFailedCounter());
                                    List<Integer> committed = readCommittedRowIds(outputDir);
                                    Assertions.assertEquals(
                                            expectedBeforeBatch3, new HashSet<>(committed));
                                    Assertions.assertEquals(
                                            expectedBeforeBatch3.size(),
                                            committed.size(),
                                            "C2 LocalFile commit must deliver exact batch 1+2 rows without loss or duplication: "
                                                    + committed);
                                });

                scenario.triggerRestoreFailure.set(true);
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
                                                    >= 1);
                                });
                scenario.allowBatch3.set(true);
            }

            // 4. Verify exact total rows on disk after restore + batch 3 checkpoint commit.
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
                                                >= 1);
                                List<Integer> committed = readCommittedRowIds(outputDir);
                                Assertions.assertEquals(expectedAllRows, new HashSet<>(committed));
                                Assertions.assertEquals(
                                        expectedAllRows.size(),
                                        committed.size(),
                                        "Exact LocalFile output rows without loss or duplication expected after restore: "
                                                + committed);
                            });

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
            scenario.releaseEnumeratorCp1.countDown();
            SCENARIOS.remove(scenarioId);
        }
    }

    private static List<Integer> readCommittedRowIds(Path outputDir) throws IOException {
        if (!Files.exists(outputDir)) {
            return Collections.emptyList();
        }
        List<Integer> rows = new ArrayList<>();
        try (Stream<Path> walk = Files.walk(outputDir)) {
            List<Path> files = new ArrayList<>();
            walk.filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().startsWith("."))
                    .forEach(files::add);
            for (Path file : files) {
                for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                    String trimmed = line.trim();
                    if (!trimmed.isEmpty()) {
                        rows.add(Integer.parseInt(trimmed));
                    }
                }
            }
        }
        return rows;
    }

    @SuppressWarnings("unchecked")
    private <T extends Task> T findCoordinatorTask(long jobId, Class<T> taskClass) {
        JobMaster master = server.getCoordinatorService().getJobMaster(jobId);
        if (master == null || master.getPhysicalPlan() == null) {
            return null;
        }
        for (PhysicalVertex vertex :
                master.getPhysicalPlan().getPipelineList().get(0).getCoordinatorVertexList()) {
            try {
                for (Task task :
                        server.getTaskExecutionService()
                                .getExecutionContext(vertex.getTaskGroupLocation())
                                .getTaskGroup()
                                .getTasks()) {
                    if (taskClass.isInstance(task)) {
                        return (T) task;
                    }
                }
            } catch (Exception ignored) {
                // Task group may not be deployed yet.
            }
        }
        return null;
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

    private LogicalDag buildLocalFileLogicalDag(
            long jobId,
            String scenarioId,
            Path outputDir,
            Path tmpDir,
            long checkpointIntervalMs,
            int tolerableFailedCheckpoints) {
        IdGenerator idGenerator = new IdGenerator();
        JobContext jobContext = new JobContext(jobId);
        jobContext.setJobMode(JobMode.STREAMING);
        jobContext.setEnableCheckpoint(true);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("tolerable-cp-localfile-" + jobId);
        jobConfig.setJobContext(jobContext);
        jobConfig.getEnvOptions().put(EnvCommonOptions.JOB_MODE.key(), JobMode.STREAMING);
        jobConfig
                .getEnvOptions()
                .put(EnvCommonOptions.CHECKPOINT_INTERVAL.key(), checkpointIntervalMs);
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

        LocalFileTestSource source = new LocalFileTestSource(scenarioId, catalogTable);
        source.setJobContext(jobContext);
        SourceAction<SeaTunnelRow, SubtaskOffsetSplit, EnumeratorState> sourceAction =
                new SourceAction<>(
                        idGenerator.getNextId(),
                        "tolerable-localfile-source",
                        source,
                        Collections.emptySet(),
                        Collections.emptySet());
        sourceAction.setParallelism(2);
        LogicalVertex sourceVertex = new LogicalVertex(sourceAction.getId(), sourceAction, 2);

        Map<String, Object> sinkOpts = new HashMap<>();
        sinkOpts.put(FileBaseSinkOptions.FILE_PATH.key(), outputDir.toString());
        sinkOpts.put(FileBaseSinkOptions.TMP_PATH.key(), tmpDir.toString());
        sinkOpts.put(FileBaseSinkOptions.FILE_FORMAT_TYPE.key(), FileFormat.TEXT.name());
        sinkOpts.put(FileBaseSinkOptions.IS_ENABLE_TRANSACTION.key(), true);
        sinkOpts.put(FileBaseSinkOptions.FIELD_DELIMITER.key(), ",");
        sinkOpts.put(FileBaseSinkOptions.ROW_DELIMITER.key(), "\n");
        sinkOpts.put(FileBaseSinkOptions.FILE_NAME_EXPRESSION.key(), "${transactionId}");
        sinkOpts.put(FileBaseSinkOptions.SINGLE_FILE_MODE.key(), false);
        sinkOpts.put(FileBaseSinkOptions.CREATE_EMPTY_FILE_WHEN_NO_DATA.key(), false);
        sinkOpts.put(FileBaseSinkOptions.DATA_SAVE_MODE.key(), DataSaveMode.APPEND_DATA.name());
        sinkOpts.put(
                FileBaseSinkOptions.SCHEMA_SAVE_MODE.key(),
                SchemaSaveMode.CREATE_SCHEMA_WHEN_NOT_EXIST.name());

        InstrumentedLocalFileSink sink =
                new InstrumentedLocalFileSink(
                        scenarioId, ReadonlyConfig.fromMap(sinkOpts), catalogTable);
        sink.setJobContext(jobContext);
        SinkAction<SeaTunnelRow, FileSinkState, FileCommitInfo, FileAggregatedCommitInfo>
                sinkAction =
                        new SinkAction<>(
                                idGenerator.getNextId(),
                                "LocalFile",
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

    private static final class LocalFileScenario {
        final long jobId;
        final Path outputDir;
        final CheckpointStorage checkpointStorage;
        final boolean failAfterC2PersistBeforeCommit;
        final CountDownLatch enumeratorAtCp1 = new CountDownLatch(1);
        final CountDownLatch releaseEnumeratorCp1 = new CountDownLatch(1);
        final CountDownLatch subtask0SnapshottedCp1 = new CountDownLatch(1);
        final AtomicBoolean allowBatch2 = new AtomicBoolean(false);
        final AtomicBoolean allowBatch3 = new AtomicBoolean(false);
        final AtomicBoolean triggerRestoreFailure = new AtomicBoolean(false);
        final AtomicBoolean restoreFailureInjected = new AtomicBoolean(false);
        final AtomicBoolean c2PersistedBeforeCommitFailure = new AtomicBoolean(false);
        final AtomicBoolean restoreCommitInvoked = new AtomicBoolean(false);
        final Set<Integer> writtenRows = ConcurrentHashMap.newKeySet();
        final Map<Integer, AtomicInteger> sourceEmitCounts = new ConcurrentHashMap<>();

        LocalFileScenario(
                long jobId,
                Path outputDir,
                CheckpointStorage checkpointStorage,
                boolean failAfterC2PersistBeforeCommit) {
            this.jobId = jobId;
            this.outputDir = outputDir;
            this.checkpointStorage = checkpointStorage;
            this.failAfterC2PersistBeforeCommit = failAfterC2PersistBeforeCommit;
        }

        void maybeFailAfterC2PersistenceBeforeCommit(
                List<FileAggregatedCommitInfo> aggregatedCommitInfos) throws IOException {
            if (!failAfterC2PersistBeforeCommit || c2PersistedBeforeCommitFailure.get()) {
                return;
            }
            try {
                List<PipelineState> stored =
                        checkpointStorage.getCheckpointsByJobIdAndPipelineId(
                                String.valueOf(jobId), "1");
                boolean c2Persisted =
                        stored.stream().anyMatch(state -> state.getCheckpointId() >= 2L);
                if (c2Persisted && c2PersistedBeforeCommitFailure.compareAndSet(false, true)) {
                    Assertions.assertTrue(
                            aggregatedCommitInfos.size() >= 2,
                            "Carried-forward C1 + C2 batches must both arrive at commit");
                    Assertions.assertTrue(
                            readCommittedRowIds(outputDir).isEmpty(),
                            "No LocalFile output may be committed before simulated post-persist crash");
                    throw new IOException(
                            "Simulated crash after C2 persistence before LocalFile commit");
                }
            } catch (IOException e) {
                throw e;
            } catch (Exception e) {
                throw new IOException("Failed to inspect checkpoint storage before commit", e);
            }
        }
    }

    /**
     * Thin test-only wrapper around the real {@link LocalFileSink} that preserves 100% of {@code
     * BaseFileSinkWriter} and {@code FileSinkAggregatedCommitter} filesystem behavior while
     * exposing write/snapshot observation latches and an optional crash injection right before the
     * first post-C2 commit.
     */
    private static final class InstrumentedLocalFileSink
            implements SeaTunnelSink<
                    SeaTunnelRow, FileSinkState, FileCommitInfo, FileAggregatedCommitInfo> {
        private static final long serialVersionUID = 1L;
        private final String scenarioId;
        private final LocalFileSink delegate;

        InstrumentedLocalFileSink(
                String scenarioId, ReadonlyConfig readonlyConfig, CatalogTable catalogTable) {
            this.scenarioId = scenarioId;
            this.delegate = new LocalFileSink(readonlyConfig, catalogTable);
        }

        @Override
        public String getPluginName() {
            return delegate.getPluginName();
        }

        @Override
        public void setJobContext(JobContext jobContext) {
            delegate.setJobContext(jobContext);
        }

        @Override
        public Optional<CatalogTable> getWriteCatalogTable() {
            return delegate.getWriteCatalogTable();
        }

        @Override
        public SinkWriter<SeaTunnelRow, FileCommitInfo, FileSinkState> createWriter(
                SinkWriter.Context context) {
            return new ObservingFileSinkWriter(
                    scenarioId, context.getIndexOfSubtask(), delegate.createWriter(context));
        }

        @Override
        public SinkWriter<SeaTunnelRow, FileCommitInfo, FileSinkState> restoreWriter(
                SinkWriter.Context context, List<FileSinkState> states) {
            return new ObservingFileSinkWriter(
                    scenarioId,
                    context.getIndexOfSubtask(),
                    delegate.restoreWriter(context, states));
        }

        @Override
        public Optional<Serializer<FileCommitInfo>> getCommitInfoSerializer() {
            return delegate.getCommitInfoSerializer();
        }

        @Override
        public Optional<Serializer<FileAggregatedCommitInfo>> getAggregatedCommitInfoSerializer() {
            return delegate.getAggregatedCommitInfoSerializer();
        }

        @Override
        public Optional<Serializer<FileSinkState>> getWriterStateSerializer() {
            return delegate.getWriterStateSerializer();
        }

        @Override
        public Optional<SinkAggregatedCommitter<FileCommitInfo, FileAggregatedCommitInfo>>
                createAggregatedCommitter() {
            SinkAggregatedCommitter<FileCommitInfo, FileAggregatedCommitInfo> committer =
                    delegate.createAggregatedCommitter()
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "LocalFileSink must provide FileSinkAggregatedCommitter"));
            return Optional.of(new ObservingFileAggregatedCommitter(scenarioId, committer));
        }
    }

    private static final class ObservingFileSinkWriter
            implements SinkWriter<SeaTunnelRow, FileCommitInfo, FileSinkState> {
        private final String scenarioId;
        private final int subtaskIndex;
        private final SinkWriter<SeaTunnelRow, FileCommitInfo, FileSinkState> delegate;

        ObservingFileSinkWriter(
                String scenarioId,
                int subtaskIndex,
                SinkWriter<SeaTunnelRow, FileCommitInfo, FileSinkState> delegate) {
            this.scenarioId = scenarioId;
            this.subtaskIndex = subtaskIndex;
            this.delegate = delegate;
        }

        @Override
        public void write(SeaTunnelRow element) throws IOException {
            delegate.write(element);
            LocalFileScenario scenario = SCENARIOS.get(scenarioId);
            if (scenario != null) {
                scenario.writtenRows.add((Integer) element.getField(0));
            }
        }

        @Override
        public Optional<FileCommitInfo> prepareCommit() throws IOException {
            return delegate.prepareCommit();
        }

        @Override
        public void abortPrepare() {
            delegate.abortPrepare();
        }

        @Override
        public List<FileSinkState> snapshotState(long checkpointId) throws IOException {
            List<FileSinkState> states = delegate.snapshotState(checkpointId);
            LocalFileScenario scenario = SCENARIOS.get(scenarioId);
            if (scenario != null && subtaskIndex == 0 && checkpointId == 1L) {
                scenario.subtask0SnapshottedCp1.countDown();
            }
            return states;
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    private static final class ObservingFileAggregatedCommitter
            implements SinkAggregatedCommitter<FileCommitInfo, FileAggregatedCommitInfo> {
        private static final long serialVersionUID = 1L;
        private final String scenarioId;
        private final SinkAggregatedCommitter<FileCommitInfo, FileAggregatedCommitInfo> delegate;

        ObservingFileAggregatedCommitter(
                String scenarioId,
                SinkAggregatedCommitter<FileCommitInfo, FileAggregatedCommitInfo> delegate) {
            this.scenarioId = scenarioId;
            this.delegate = delegate;
        }

        @Override
        public void init() {
            delegate.init();
        }

        @Override
        public List<FileAggregatedCommitInfo> commit(
                List<FileAggregatedCommitInfo> aggregatedCommitInfos) throws IOException {
            LocalFileScenario scenario = SCENARIOS.get(scenarioId);
            if (scenario != null) {
                scenario.maybeFailAfterC2PersistenceBeforeCommit(aggregatedCommitInfos);
            }
            return delegate.commit(aggregatedCommitInfos);
        }

        @Override
        public List<FileAggregatedCommitInfo> restoreCommit(
                List<FileAggregatedCommitInfo> aggregatedCommitInfos) throws IOException {
            LocalFileScenario scenario = SCENARIOS.get(scenarioId);
            if (scenario != null && !aggregatedCommitInfos.isEmpty()) {
                scenario.restoreCommitInvoked.set(true);
            }
            return delegate.restoreCommit(aggregatedCommitInfos);
        }

        @Override
        public FileAggregatedCommitInfo combine(List<FileCommitInfo> commitInfos) {
            return delegate.combine(commitInfos);
        }

        @Override
        public void abort(List<FileAggregatedCommitInfo> aggregatedCommitInfos) throws Exception {
            delegate.abort(aggregatedCommitInfos);
        }

        @Override
        public void close() throws IOException {
            delegate.close();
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

    private static final class LocalFileTestSource
            implements SeaTunnelSource<SeaTunnelRow, SubtaskOffsetSplit, EnumeratorState> {
        private static final long serialVersionUID = 1L;
        private final String scenarioId;
        private final CatalogTable catalogTable;

        LocalFileTestSource(String scenarioId, CatalogTable catalogTable) {
            this.scenarioId = scenarioId;
            this.catalogTable = catalogTable;
        }

        @Override
        public String getPluginName() {
            return "LocalFileTolerableTestSource";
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
            return new LocalFileTestSourceReader(scenarioId, readerContext);
        }

        @Override
        public SourceSplitEnumerator<SubtaskOffsetSplit, EnumeratorState> createEnumerator(
                SourceSplitEnumerator.Context<SubtaskOffsetSplit> enumeratorContext) {
            return new LocalFileTestEnumerator(scenarioId, enumeratorContext, new HashSet<>());
        }

        @Override
        public SourceSplitEnumerator<SubtaskOffsetSplit, EnumeratorState> restoreEnumerator(
                SourceSplitEnumerator.Context<SubtaskOffsetSplit> enumeratorContext,
                EnumeratorState checkpointState) {
            return new LocalFileTestEnumerator(
                    scenarioId, enumeratorContext, new HashSet<>(checkpointState.assignedSubtasks));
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

    private static final class LocalFileTestEnumerator
            implements SourceSplitEnumerator<SubtaskOffsetSplit, EnumeratorState> {
        private final String scenarioId;
        private final Context<SubtaskOffsetSplit> context;
        private final Set<Integer> assignedSubtasks;
        private final Set<Integer> registeredReaders = new HashSet<>();
        private final Map<Integer, List<SubtaskOffsetSplit>> restoredSplits = new HashMap<>();

        LocalFileTestEnumerator(
                String scenarioId,
                Context<SubtaskOffsetSplit> context,
                Set<Integer> assignedSubtasks) {
            this.scenarioId = scenarioId;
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
        public EnumeratorState snapshotState(long checkpointId) throws Exception {
            LocalFileScenario scenario = SCENARIOS.get(scenarioId);
            if (scenario != null && checkpointId == 1L) {
                scenario.enumeratorAtCp1.countDown();
                scenario.releaseEnumeratorCp1.await(30, TimeUnit.SECONDS);
            }
            return new EnumeratorState(new HashSet<>(assignedSubtasks));
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
    }

    private static final class LocalFileTestSourceReader
            implements SourceReader<SeaTunnelRow, SubtaskOffsetSplit> {
        private final String scenarioId;
        private final Context context;
        private volatile SubtaskOffsetSplit split;

        LocalFileTestSourceReader(String scenarioId, Context context) {
            this.scenarioId = scenarioId;
            this.context = context;
        }

        @Override
        public void open() {}

        @Override
        public void close() {}

        @Override
        public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
            LocalFileScenario scenario = SCENARIOS.get(scenarioId);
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
        public List<SubtaskOffsetSplit> snapshotState(long checkpointId) {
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
}
