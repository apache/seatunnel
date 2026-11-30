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

package org.apache.seatunnel.engine.e2e.batchsavepoint;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Regression guard for the restore side of a stop-with-savepoint request taken on a BATCH job whose
 * periodic checkpointing is disabled.
 *
 * <p>When a BATCH job does not configure {@code env.checkpoint.interval}, {@code
 * JobMaster#createJobCheckpointConfig} turns periodic checkpointing off: the coordinator never
 * schedules a checkpoint by itself. A client stop-with-savepoint request is still a user-triggered
 * checkpoint, so the engine accepts it and stores the savepoint (the coordinator has no enable gate
 * in {@code startSavepoint}). Before this fix the restore path was gated on the same {@code
 * checkpointConfig.isCheckpointEnable()} flag in {@code CheckpointManager}: it skipped loading the
 * stored savepoint, every task was started without restore state, and the restored job silently
 * re-read the source from the beginning. The user asked for a recovery point and got a replay
 * instead, which duplicated every row that the original run had already written.
 *
 * <p>The job under test is a plain BATCH {@code FakeSource -> test sink} pipeline (source and sink
 * are only fixtures; no Transform, SQL, connector or format behaviour is involved) that writes 6000
 * rows with a short delay per row, so the savepoint is taken while the single split still has
 * unread rows. The test asserts:
 *
 * <ol>
 *   <li>while the job runs, no periodic checkpoint exists, which proves checkpointing is really
 *       disabled for this job;
 *   <li>the stop-with-savepoint request completes, the job ends {@code SAVEPOINT_DONE}, and the
 *       savepoint is readable through the client;
 *   <li>the original run stopped before consuming the whole split;
 *   <li>a savepoint restore of the same job id reaches {@code FINISHED} and resumes the source
 *       instead of replaying it: the rows written by the restored incarnation are fewer than the
 *       rows already written by the original one would require, and together the two incarnations
 *       cover the whole split.
 * </ol>
 *
 * <p>On an engine without this fix the restored incarnation re-reads all 6000 rows, so assertion 4
 * fails with the restored sink having consumed the full row count. The test guards the restore
 * branch that loads the savepoint even though periodic checkpointing is disabled.
 */
@Slf4j
public class BatchSavepointRestoreCheckpointDisabledIT {

    /** Job config template; the dynamic_* placeholders are replaced before submission. */
    private static final String TEST_TEMPLATE_FILE_NAME =
            "batch-savepoint-checkpoint-disabled/batch_fake_to_batch_savepoint_count_sink_template.conf";

    /** Placeholder key in the template substituted with the sink output directory. */
    private static final String DYNAMIC_OUTPUT_PATH = "dynamic_output_path";

    /** Placeholder key in the template substituted with the source row count. */
    private static final String DYNAMIC_ROW_NUM = "dynamic_row_num";

    /** Placeholder key in the template substituted with the sink per-row delay. */
    private static final String DYNAMIC_WRITE_DELAY_MILLIS = "dynamic_write_delay_millis";

    /** Placeholder key in the template substituted with the source/sink parallelism. */
    private static final String DYNAMIC_TEST_PARALLELISM = "dynamic_test_parallelism";

    /**
     * More rows than {@code FakeSourceReader#MAX_ROWS_PER_POLL}, so the savepoint barrier can be
     * injected while the single split still has unread rows, and few enough to finish in seconds.
     */
    private static final long TEST_ROW_NUM = 6_000L;

    /** Keeps the BATCH job alive long enough to inject the savepoint between source batches. */
    private static final long WRITE_DELAY_MILLIS = 1L;

    /** One chained source-and-sink task keeps the resume accounting simple. */
    private static final int TEST_PARALLELISM = 1;

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 120;

    private static final long JOB_RUNNING_TIMEOUT_SECONDS = 120;

    private static final long SAVEPOINT_TIMEOUT_SECONDS = 180;

    private static final long JOB_COMPLETE_TIMEOUT_SECONDS = 240;

    @Test
    public void testRestoreResumesSourceInsteadOfReplayingTheSplit() throws Exception {
        String testCaseName = "testRestoreResumesSourceInsteadOfReplayingTheSplit";
        String testClusterName = "BatchSavepointRestoreCheckpointDisabledIT_" + testCaseName;

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig masterConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig jobSeaTunnelConfig = getSeaTunnelConfig(testClusterName);
        // A per-invocation directory keeps simultaneous or interrupted runs from deleting each
        // other's output and generated config.
        Path invocationDir = Files.createTempDirectory("batch-savepoint-" + testCaseName + "-");
        Path outputDir = invocationDir.resolve("sink-output");
        Files.createDirectories(outputDir);

        try {
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            HazelcastInstanceImpl clusterNode = masterNode;
            Awaitility.await()
                    .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, clusterNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            String confPath = createJobConfig(testCaseName, outputDir);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(confPath, jobConfig, jobSeaTunnelConfig);
            ClientJobProxy originalJob = jobExecutionEnv.execute();
            long jobId = originalJob.getJobId();

            Awaitility.await()
                    .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, originalJob.getJobStatus()));

            // Checkpointing is disabled for this BATCH job: the running job has no periodic
            // checkpoint at all.
            assertNoPeriodicCheckpoint(jobClient, jobId, "while the original job is running");

            // Stop with a savepoint while the split still has unread rows. The request is armed
            // before the first observation poll so that no test-thread work sits between seeing a
            // written row and asking for the savepoint; the main thread only waits for the terminal
            // status, which is the completion signal.
            SeaTunnelClient savepointClient = engineClient;
            CompletableFuture<Void> savepoint =
                    CompletableFuture.runAsync(
                            () -> {
                                Awaitility.await()
                                        .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                                        .pollInterval(50, TimeUnit.MILLISECONDS)
                                        .untilAsserted(
                                                () ->
                                                        Assertions.assertTrue(
                                                                rowsWritten(outputDir) > 0,
                                                                "The original job has not written"
                                                                        + " any row yet"));
                                savepointClient.savePointJob(jobId);
                            });

            Awaitility.await()
                    .atMost(SAVEPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                // Surface the failure of the asynchronous trigger instead of
                                // waiting out the whole budget and reporting only a status
                                // mismatch; a non-AssertionError also stops the polling at once.
                                if (savepoint.isCompletedExceptionally()) {
                                    savepoint.join();
                                }
                                JobStatus statusAfterStop = originalJob.getJobStatus();
                                if (statusAfterStop != null
                                        && statusAfterStop.isEndState()
                                        && !JobStatus.SAVEPOINT_DONE.equals(statusAfterStop)) {
                                    throw new IllegalStateException(
                                            "The original job reached "
                                                    + statusAfterStop
                                                    + " before the savepoint request completed");
                                }
                                Assertions.assertEquals(JobStatus.SAVEPOINT_DONE, statusAfterStop);
                            });
            savepoint.get(SAVEPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            List<JobPipelineCheckpointData> savepoints =
                    jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT);
            Assertions.assertFalse(
                    savepoints.isEmpty(),
                    "The stop-with-savepoint request must store a readable savepoint");
            savepoints.forEach(
                    savepointData ->
                            Assertions.assertEquals(
                                    CheckpointType.SAVEPOINT_TYPE,
                                    savepointData.getCheckpointType(),
                                    "Unexpected checkpoint type: " + savepointData));
            // Repeated after the savepoint: the engine-level interval is short enough that a job
            // which inherited it instead of disabling checkpointing would have stored a periodic
            // checkpoint by now, so the precondition above cannot pass silently on such a job.
            assertNoPeriodicCheckpoint(jobClient, jobId, "by the time the savepoint completed");

            long originalRunRows = rowsWritten(outputDir);
            Set<String> filesBeforeRestore = sinkFiles(outputDir);
            Assertions.assertTrue(
                    originalRunRows > 0, "The original job must have written rows before the stop");
            Assertions.assertTrue(
                    originalRunRows < TEST_ROW_NUM,
                    "The savepoint must be taken while the split still has unread rows, but the"
                            + " original job already consumed the whole split");

            // Restore the savepoint into the same job id, like the client restore API does.
            JobConfig restoreJobConfig = new JobConfig();
            restoreJobConfig.setName(testCaseName + "_restore");
            ClientJobProxy restoredJob =
                    engineClient
                            .restoreExecutionContext(
                                    confPath, restoreJobConfig, jobSeaTunnelConfig, jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId,
                    restoredJob.getJobId(),
                    "A savepoint restore must keep the source job id");

            CompletableFuture<JobResult> completeFuture =
                    CompletableFuture.supplyAsync(restoredJob::waitForJobCompleteV2);
            JobResult restoredResult =
                    completeFuture.get(JOB_COMPLETE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    JobStatus.FINISHED,
                    restoredResult.getStatus(),
                    "The restored BATCH job must finish, but ended with " + restoredResult);

            Map<String, Long> restoredFiles = new HashMap<>(countRowsByFile(outputDir));
            restoredFiles.keySet().removeAll(filesBeforeRestore);
            long restoredRows = restoredFiles.values().stream().mapToLong(Long::longValue).sum();

            log.info(
                    "Original run wrote {} rows, restored run wrote {} rows (job {})",
                    originalRunRows,
                    restoredRows,
                    jobId);
            Assertions.assertTrue(restoredRows > 0, "The restored job did not write any row");
            Assertions.assertTrue(
                    restoredRows < TEST_ROW_NUM,
                    "The restored job re-read the whole source split instead of resuming from the"
                            + " savepoint: restored rows="
                            + restoredRows
                            + ", source rows="
                            + TEST_ROW_NUM);
            // The savepoint is taken at a record boundary and the sink writes every row before the
            // split offset advances, so the two incarnations must cover the split exactly: a
            // smaller sum means lost rows, a larger one means the restored run replayed a prefix.
            Assertions.assertEquals(
                    TEST_ROW_NUM,
                    originalRunRows + restoredRows,
                    "The two incarnations must cover the split exactly: original="
                            + originalRunRows
                            + ", restored="
                            + restoredRows
                            + ", source rows="
                            + TEST_ROW_NUM);

            // The savepoint is the only recovery point of this job and must survive the restore.
            Assertions.assertFalse(
                    jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT).isEmpty(),
                    "The restored job must not delete the savepoint it was restored from");
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }
            if (workerNode != null) {
                workerNode.shutdown();
            }
            if (masterNode != null) {
                masterNode.shutdown();
            }
            try {
                deleteRecursively(invocationDir);
            } catch (IOException e) {
                log.warn("Failed to delete the invocation directory {}", invocationDir, e);
            }
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Lower the engine-level interval so the "checkpointing is disabled" precondition is
        // observable: a job that inherited this default instead of disabling checkpointing would
        // complete a periodic checkpoint within these seconds-long runs.
        seaTunnelConfig.getEngineConfig().getCheckpointConfig().setCheckpointInterval(1_000L);
        return seaTunnelConfig;
    }

    private static String createJobConfig(@NonNull String testCaseName, @NonNull Path outputDir)
            throws IOException {
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_OUTPUT_PATH, outputDir.toString());
        valueMap.put(DYNAMIC_ROW_NUM, String.valueOf(TEST_ROW_NUM));
        valueMap.put(DYNAMIC_WRITE_DELAY_MILLIS, String.valueOf(WRITE_DELAY_MILLIS));
        valueMap.put(DYNAMIC_TEST_PARALLELISM, String.valueOf(TEST_PARALLELISM));

        String targetConfigFilePath =
                outputDir.getParent().resolve(testCaseName + ".conf").toString();
        TestUtils.createTestConfigFileFromTemplate(
                TEST_TEMPLATE_FILE_NAME, valueMap, targetConfigFilePath);
        return targetConfigFilePath;
    }

    /**
     * Asserts that the job stored no periodic checkpoint entry.
     *
     * @param when short description of the point in the test, used in the failure message
     */
    private static void assertNoPeriodicCheckpoint(
            @NonNull JobClient jobClient, long jobId, @NonNull String when) {
        Assertions.assertTrue(
                jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT).stream()
                        .noneMatch(
                                data ->
                                        data.getCheckpointType() == CheckpointType.CHECKPOINT_TYPE
                                                || data.getCheckpointType()
                                                        == CheckpointType.COMPLETED_POINT_TYPE),
                "A BATCH job without env.checkpoint.interval must not complete periodic checkpoints "
                        + when);
    }

    /** Removes the per-invocation directory that holds the generated config and the sink output. */
    private static void deleteRecursively(@NonNull Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
                Files.deleteIfExists(path);
            }
        }
    }

    /** Sums the rows written by every sink writer file in the output directory. */
    private static long rowsWritten(@NonNull Path outputDir) throws IOException {
        return countRowsByFile(outputDir).values().stream().mapToLong(Long::longValue).sum();
    }

    private static Set<String> sinkFiles(@NonNull Path outputDir) throws IOException {
        if (!Files.isDirectory(outputDir)) {
            return Collections.emptySet();
        }
        try (Stream<Path> files = Files.list(outputDir)) {
            return files.filter(Files::isRegularFile)
                    .map(path -> path.getFileName().toString())
                    .collect(Collectors.toSet());
        }
    }

    private static Map<String, Long> countRowsByFile(@NonNull Path outputDir) throws IOException {
        if (!Files.isDirectory(outputDir)) {
            return Collections.emptyMap();
        }
        Map<String, Long> counts = new HashMap<>();
        try (Stream<Path> files = Files.list(outputDir)) {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                counts.put(
                        file.getFileName().toString(),
                        (long) Files.readAllLines(file, StandardCharsets.UTF_8).size());
            }
        }
        return counts;
    }
}
