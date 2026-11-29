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
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.imap.storage.api.exception.IMapStorageException;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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
 * {@code id} values give a stable recovery oracle ({@code 1..N}).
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
    private static final int MIN_ID_BEFORE_CANCEL = ROWS_PER_SPLIT;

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
            if (checkpointStorage.getAllCheckpoints(String.valueOf(jobId)).isEmpty()) {
                Thread.sleep(100L);
                continue;
            }
            Set<Integer> ids = readOutputIds();
            int maxId = ids.stream().mapToInt(Integer::intValue).max().orElse(0);
            if (maxId >= TOTAL_ROW_COUNT) {
                Assertions.fail("source finished before cancel gate (maxId=" + maxId + ")");
            }
            if (maxId >= MIN_ID_BEFORE_CANCEL && maxId < TOTAL_ROW_COUNT) {
                assertContiguousPrefix(ids, maxId);
                readyToCancel = true;
                break;
            }
            Thread.sleep(100L);
        }
        Assertions.assertTrue(
                readyToCancel, "timed out waiting for checkpointed first batch in the sink");

        Set<Integer> idsBeforeCancel = readOutputIds();
        int maxIdBeforeCancel =
                idsBeforeCancel.stream().mapToInt(Integer::intValue).max().orElse(0);
        assertContiguousPrefix(idsBeforeCancel, maxIdBeforeCancel);
        Assertions.assertTrue(
                maxIdBeforeCancel < TOTAL_ROW_COUNT,
                "cancel gate must fire before the finite source completes");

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

        startJob(jobId, STREAM_CONF_MONITOR_FT_PATH, true);
        await().atMost(120, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        server.getCoordinatorService().getJobStatus(jobId)));

        await().pollInterval(500, TimeUnit.MILLISECONDS)
                .atMost(300, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Set<Integer> idsAfterRestore = readOutputIds();
                            Assertions.assertEquals(
                                    TOTAL_ROW_COUNT,
                                    idsAfterRestore.size(),
                                    "restore must replay the retained suffix and finish the finite source");
                            assertContiguousPrefix(idsAfterRestore, TOTAL_ROW_COUNT);
                        });
        Set<Integer> idsAfterRestore = readOutputIds();
        Assertions.assertTrue(
                idsAfterRestore.stream().mapToInt(Integer::intValue).max().orElse(0)
                        > maxIdBeforeCancel,
                "restored output must include ids not present before cancel");
    }

    private static void assertContiguousPrefix(Set<Integer> ids, int expectedMaxId) {
        Set<Integer> expected =
                IntStream.rangeClosed(1, expectedMaxId).boxed().collect(Collectors.toSet());
        Assertions.assertEquals(
                expected, ids, "output ids must be the contiguous prefix 1.." + expectedMaxId);
    }

    private static Set<Integer> readOutputIds() {
        Path root = Paths.get(OUTPUT_DIR);
        if (!Files.exists(root)) {
            return new HashSet<>();
        }
        Set<Integer> ids = new HashSet<>();
        try (Stream<Path> paths = Files.walk(root)) {
            paths.filter(Files::isRegularFile)
                    .forEach(
                            path -> {
                                try (Stream<String> lines = Files.lines(path)) {
                                    lines.filter(line -> !line.isBlank())
                                            .forEach(
                                                    line -> {
                                                        String[] parts = line.split("\t");
                                                        if (parts.length > 0) {
                                                            ids.add(
                                                                    Integer.parseInt(
                                                                            parts[0].trim()));
                                                        }
                                                    });
                                } catch (IOException e) {
                                    throw new UncheckedIOException(e);
                                }
                            });
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return ids;
    }
}
