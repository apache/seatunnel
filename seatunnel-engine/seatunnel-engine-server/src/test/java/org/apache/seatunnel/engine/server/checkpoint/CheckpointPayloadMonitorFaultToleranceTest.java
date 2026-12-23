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

import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceSplit;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.imap.storage.api.exception.IMapStorageException;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.mockito.Mockito;

import com.hazelcast.internal.serialization.Data;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;

/**
 * Engine fault-tolerance coverage for payload vs monitor isolation: a real running job must keep
 * its durable checkpoint payload when auxiliary monitor cleanup fails on cancel.
 *
 * <p>{@code row.num = 4000} with {@code split.num = 8} yields eight splits of 500 rows each
 * (FakeSource uses {@code ceil(row.num / split.num)} rows per split). Paced {@code
 * split.read-interval} lets periodic checkpoints observe split-by-split progress. Auto-increment
 * {@code id} values give a stable recovery oracle ({@code 1..N}). The cancel gate reads the source
 * position stored in the retained checkpoint, and the restored job must append only the rows still
 * remaining at that position.
 */
@DisabledOnOs(OS.WINDOWS)
public class CheckpointPayloadMonitorFaultToleranceTest extends AbstractSeaTunnelServerTest {

    private static final String STREAM_CONF_MONITOR_FT_PATH =
            "stream_fakesource_to_file_monitor_ft.conf";

    private static final String OUTPUT_DIR = "/tmp/hive/warehouse/monitor_ft_pr12081";

    private static final int TOTAL_ROW_COUNT = 4000;

    /** {@code ceil(row.num / split.num)} for the monitor-ft conf ({@code 4000 / 8}). */
    private static final int ROWS_PER_SPLIT = TOTAL_ROW_COUNT / 8;

    /** Cancel after at least one full split (500 ids) is durable and checkpointed. */
    private static final int MIN_COMMITTED_ROWS = ROWS_PER_SPLIT;

    /**
     * Longer than {@code split.read-interval}. Once the expected suffix is visible, another split
     * would be written inside this window if the source still had rows beyond the checkpoint.
     */
    private static final long QUIESCENT_WINDOW_MILLIS = 5_000L;

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig seaTunnelConfig = super.loadSeaTunnelConfig();
        CheckpointConfig checkpointConfig = seaTunnelConfig.getEngineConfig().getCheckpointConfig();
        checkpointConfig.setRetainAfterJobCancelled(true);
        seaTunnelConfig.getEngineConfig().setCheckpointConfig(checkpointConfig);
        return seaTunnelConfig;
    }

    @Test
    public void canceledRunningJobRetainsCheckpointWhenMonitorCleanupFails() throws Exception {
        long jobId = System.currentTimeMillis();
        CheckpointStorage checkpointStorage = server.getCheckpointService().getCheckpointStorage();
        FileUtils.deleteFile(OUTPUT_DIR);
        FileUtils.createNewDir(OUTPUT_DIR);

        startJob(jobId, STREAM_CONF_MONITOR_FT_PATH, false);
        await().atMost(120, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        server.getCoordinatorService().getJobStatus(jobId)));

        long cancelGateDeadlineMillis = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(180);
        boolean readyToCancel = false;
        while (System.currentTimeMillis() < cancelGateDeadlineMillis) {
            if (!JobStatus.RUNNING.equals(server.getCoordinatorService().getJobStatus(jobId))) {
                Assertions.fail("job left RUNNING before the cancel gate");
            }
            SourcePosition position = readRetainedSourcePosition(String.valueOf(jobId));
            if (position == null) {
                Thread.sleep(100L);
                continue;
            }
            Set<Integer> ids = readOutputIds();
            int maxId = ids.stream().mapToInt(Integer::intValue).max().orElse(0);
            if (maxId >= TOTAL_ROW_COUNT) {
                Assertions.fail("source finished before cancel gate (maxId=" + maxId + ")");
            }
            if (position.consumedRows >= MIN_COMMITTED_ROWS
                    && position.consumedRows < TOTAL_ROW_COUNT
                    && maxId >= position.consumedRows
                    && maxId < TOTAL_ROW_COUNT
                    && containsPrefix(ids, position.consumedRows)) {
                readyToCancel = true;
                break;
            }
            Thread.sleep(100L);
        }
        Assertions.assertTrue(
                readyToCancel,
                "timed out waiting for a retained source position and the matching sink prefix");

        CheckpointMonitorService realMonitor = server.getCheckpointMonitorService();
        CheckpointMonitorService spiedMonitor = Mockito.spy(realMonitor);
        doThrow(new IMapStorageException("overview WAL fail-closed"))
                .when(spiedMonitor)
                .cleanupJob(eq(jobId));
        JobMaster jobMaster = server.getCoordinatorService().getJobMaster(jobId);
        Assertions.assertNotNull(jobMaster, "job master must exist while the job is RUNNING");
        ReflectionUtils.setField(
                jobMaster.getCheckpointManager(), "checkpointMonitorService", spiedMonitor);
        server.getCoordinatorService().cancelJob(jobId);
        await().atMost(120, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        server.getCoordinatorService().getJobStatus(jobId)));

        List<PipelineState> retainedCheckpoints =
                checkpointStorage.getAllCheckpoints(String.valueOf(jobId));
        Assertions.assertFalse(
                retainedCheckpoints.isEmpty(),
                "monitor cleanup failure must not delete the durable checkpoint payload when retain is enabled");
        Mockito.verify(spiedMonitor).cleanupJob(jobId);

        SourcePosition retained = readRetainedSourcePosition(String.valueOf(jobId));
        Assertions.assertNotNull(retained, "restore must have a retained FakeSource checkpoint");
        Assertions.assertTrue(
                retainedCheckpoints.stream()
                        .anyMatch(state -> state.getCheckpointId() == retained.checkpointId),
                "retained payload must include the checkpoint that stores the source position");
        Assertions.assertTrue(
                retained.consumedRows >= MIN_COMMITTED_ROWS
                        && retained.consumedRows < TOTAL_ROW_COUNT,
                "retained source position must be a partial offset, got consumedRows="
                        + retained.consumedRows);
        Set<Integer> idsBeforeRestore = readOutputIds();
        int maxIdBeforeRestore =
                idsBeforeRestore.stream().mapToInt(Integer::intValue).max().orElse(0);
        assertContiguousPrefix(idsBeforeRestore, maxIdBeforeRestore);
        Assertions.assertTrue(
                maxIdBeforeRestore >= retained.consumedRows && maxIdBeforeRestore < TOTAL_ROW_COUNT,
                "sink prefix must cover the retained source position "
                        + retained.consumedRows
                        + " and still be short of the full source, maxId="
                        + maxIdBeforeRestore);
        Map<Path, List<Integer>> outputBeforeRestore = readOutputIdsByFile();
        // The restored job has its own id, so FakeSource auto-increment starts again at 1 and
        // writes one new id per remaining row stored in the retained checkpoint.
        List<Integer> expectedSuffix =
                IntStream.rangeClosed(1, retained.remainingRows)
                        .boxed()
                        .collect(Collectors.toList());

        long restoredJobId = jobId + 1;
        startFromRetainedCheckpoint(restoredJobId, jobId);
        await().atMost(120, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        server.getCoordinatorService()
                                                .getJobStatus(restoredJobId)));

        await().pollInterval(500, TimeUnit.MILLISECONDS)
                .atMost(300, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                assertRestoredSuffix(
                                        outputBeforeRestore,
                                        retained.consumedRows,
                                        expectedSuffix));
        Thread.sleep(QUIESCENT_WINDOW_MILLIS);
        assertRestoredSuffix(outputBeforeRestore, retained.consumedRows, expectedSuffix);
        Assertions.assertEquals(
                JobStatus.RUNNING, server.getCoordinatorService().getJobStatus(restoredJobId));
    }

    /**
     * Restores {@code sourceJobId}'s latest completed checkpoint into {@code restoredJobId}.
     * Checkpoint restore requires a distinct destination job, and it selects ordinary checkpoints
     * rather than savepoints.
     */
    private void startFromRetainedCheckpoint(long restoredJobId, long sourceJobId) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        STREAM_CONF_MONITOR_FT_PATH, String.valueOf(restoredJobId), restoredJobId);
        JobImmutableInformation information =
                new JobImmutableInformation(
                        restoredJobId,
                        "Test",
                        RestoreMode.CHECKPOINT,
                        sourceJobId,
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        Data data = nodeEngine.getSerializationService().toData(information);
        server.getCoordinatorService().submitJob(restoredJobId, data, false).join();
    }

    /**
     * Rows appended after restore are exactly the remaining rows stored at {@code
     * retainedConsumedRows}.
     */
    private static void assertRestoredSuffix(
            Map<Path, List<Integer>> outputBeforeRestore,
            int retainedConsumedRows,
            List<Integer> expectedSuffix) {
        List<Integer> appended = rowsAppendedSince(outputBeforeRestore, readOutputIdsByFile());
        List<Integer> actual = new ArrayList<>(appended);
        Collections.sort(actual);
        Assertions.assertEquals(
                expectedSuffix,
                actual,
                "restored source must emit the "
                        + expectedSuffix.size()
                        + " rows still remaining after retained position "
                        + retainedConsumedRows);
        Assertions.assertEquals(
                retainedConsumedRows + expectedSuffix.size(),
                TOTAL_ROW_COUNT,
                "retained position plus restored rows must cover the finite source");
    }

    private SourcePosition readRetainedSourcePosition(String jobId) {
        List<CompletedCheckpoint> checkpoints =
                server.getCheckpointService().getLatestCheckpoint(jobId);
        if (checkpoints.isEmpty()) {
            return null;
        }
        CompletedCheckpoint checkpoint = checkpoints.get(0);
        int remainingRows = 0;
        boolean foundSourceReader = false;
        for (Map.Entry<ActionStateKey, ActionState> entry : checkpoint.getTaskStates().entrySet()) {
            if (!entry.getKey().getName().contains("FakeSource")) {
                continue;
            }
            for (ActionSubtaskState subtaskState : entry.getValue().getSubtaskStates()) {
                if (subtaskState == null || subtaskState.getState() == null) {
                    continue;
                }
                foundSourceReader = true;
                for (byte[] stateBytes : subtaskState.getState()) {
                    if (stateBytes == null || stateBytes.length == 0) {
                        continue;
                    }
                    Object restored = SerializationUtils.deserialize(stateBytes);
                    if (!(restored instanceof FakeSourceSplit)) {
                        continue;
                    }
                    remainingRows += ((FakeSourceSplit) restored).getRowNum();
                }
            }
        }
        if (!foundSourceReader) {
            return null;
        }
        return new SourcePosition(
                checkpoint.getCheckpointId(), TOTAL_ROW_COUNT - remainingRows, remainingRows);
    }

    private static boolean containsPrefix(Set<Integer> ids, int expectedMaxId) {
        return IntStream.rangeClosed(1, expectedMaxId).allMatch(ids::contains);
    }

    private static void assertContiguousPrefix(Set<Integer> ids, int expectedMaxId) {
        Set<Integer> expected =
                IntStream.rangeClosed(1, expectedMaxId).boxed().collect(Collectors.toSet());
        Assertions.assertEquals(
                expected, ids, "output ids must be the contiguous prefix 1.." + expectedMaxId);
    }

    private static List<Integer> rowsAppendedSince(
            Map<Path, List<Integer>> before, Map<Path, List<Integer>> after) {
        List<Integer> appended = new ArrayList<>();
        for (Map.Entry<Path, List<Integer>> entry : after.entrySet()) {
            List<Integer> previous = before.getOrDefault(entry.getKey(), Collections.emptyList());
            List<Integer> current = entry.getValue();
            Assertions.assertTrue(
                    current.size() >= previous.size()
                            && current.subList(0, previous.size()).equals(previous),
                    "output file " + entry.getKey() + " changed ahead of the restored suffix");
            appended.addAll(current.subList(previous.size(), current.size()));
        }
        return appended;
    }

    private static Map<Path, List<Integer>> readOutputIdsByFile() {
        Map<Path, List<Integer>> idsByFile = new TreeMap<>();
        Path root = Paths.get(OUTPUT_DIR);
        if (!Files.exists(root)) {
            return idsByFile;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            paths.filter(Files::isRegularFile).forEach(path -> idsByFile.put(path, readIds(path)));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return idsByFile;
    }

    private static Set<Integer> readOutputIds() {
        Set<Integer> ids = new HashSet<>();
        readOutputIdsByFile().values().forEach(ids::addAll);
        return ids;
    }

    private static List<Integer> readIds(Path path) {
        List<Integer> ids = new ArrayList<>();
        try (Stream<String> lines = Files.lines(path)) {
            lines.filter(line -> !line.isBlank())
                    .forEach(
                            line -> {
                                String[] parts = line.split("\t");
                                if (parts.length > 0) {
                                    ids.add(Integer.parseInt(parts[0].trim()));
                                }
                            });
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return ids;
    }

    private static final class SourcePosition {
        private final long checkpointId;
        private final int consumedRows;
        private final int remainingRows;

        private SourcePosition(long checkpointId, int consumedRows, int remainingRows) {
            this.checkpointId = checkpointId;
            this.consumedRows = consumedRows;
            this.remainingRows = remainingRows;
        }
    }
}
