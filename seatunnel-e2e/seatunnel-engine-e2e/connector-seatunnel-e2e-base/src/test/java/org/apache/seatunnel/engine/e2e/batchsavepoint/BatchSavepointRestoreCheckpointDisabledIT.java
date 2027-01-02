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
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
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
 * <p>The job under test is a plain BATCH {@code CheckpointableSequenceSource -> test sink} pipeline
 * (source and sink are only fixtures; no Transform, SQL, connector or format behaviour is involved)
 * over the single split {@code [0, 6000)}. The source is the shared checkpointable E2E fixture,
 * which parks every reader at a configured offset of its split and does not advance again until the
 * test creates the resume file. The test therefore controls the savepoint boundary instead of
 * racing it: the original run is parked after exactly 1000 rows, which makes "the job is
 * interrupted with a non-terminal split" an observable precondition rather than a bet on execution
 * speed. The test asserts:
 *
 * <ol>
 *   <li>while the job is parked, no periodic checkpoint exists, which proves checkpointing is
 *       really disabled for this job;
 *   <li>the stop-with-savepoint request completes, the job ends {@code SAVEPOINT_DONE}, and the
 *       savepoint is readable through the client;
 *   <li>the original run is still parked at exactly {@code [0, 1000)} when the savepoint is stored,
 *       so the savepoint captures a non-terminal split;
 *   <li>after the gate is released, a savepoint restore of the same job id reaches {@code FINISHED}
 *       and resumes the source instead of replaying it: the restored incarnation writes exactly the
 *       remaining {@code [1000, 6000)} and the two incarnations cover the split {@code [0, 6000)}
 *       exactly once.
 * </ol>
 *
 * <p>On an engine without this fix the restored incarnation re-reads all 6000 rows, so the second
 * incarnation repeats {@code [0, 1000)} and assertion 4 fails on the duplicated offsets.
 */
@Slf4j
public class BatchSavepointRestoreCheckpointDisabledIT {

    /** Job config template; the dynamic_* placeholders are replaced before submission. */
    private static final String TEST_TEMPLATE_FILE_NAME =
            "batch-savepoint-checkpoint-disabled/batch_checkpointable_sequence_to_batch_savepoint_count_sink_template.conf";

    /** Placeholder key in the template substituted with the sink output directory. */
    private static final String DYNAMIC_OUTPUT_PATH = "dynamic_output_path";

    /** Placeholder key in the template substituted with the source end offset. */
    private static final String DYNAMIC_ROW_NUM = "dynamic_row_num";

    /** Placeholder key in the template substituted with the parked prefix length. */
    private static final String DYNAMIC_PARKED_ROW_NUM = "dynamic_parked_row_num";

    /** Placeholder key in the template substituted with the source gate release file. */
    private static final String DYNAMIC_RESUME_FILE = "dynamic_resume_file";

    /** Placeholder key in the template substituted with the source/sink parallelism. */
    private static final String DYNAMIC_TEST_PARALLELISM = "dynamic_test_parallelism";

    /** Whole offset range of the single source split: {@code [0, TEST_ROW_NUM)}. */
    private static final long TEST_ROW_NUM = 6_000L;

    /**
     * Offsets the original run emits before the fixture gate parks the reader. The value is also
     * the template's {@code records_per_poll}, so the run stops after exactly one full poll and the
     * parked prefix is a fixed range instead of a wall-clock guess.
     */
    private static final long PARKED_ROW_NUM = 1_000L;

    /** One chained source-and-sink task keeps the resume accounting simple. */
    private static final int TEST_PARALLELISM = 1;

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 120;

    private static final long JOB_RUNNING_TIMEOUT_SECONDS = 120;

    private static final long SAVEPOINT_TIMEOUT_SECONDS = 180;

    private static final long JOB_COMPLETE_TIMEOUT_SECONDS = 240;

    /**
     * Budget for every direct checkpoint-metadata request. Those requests are not job status polls
     * and were previously unbounded single calls: a slow or failing metadata read now retries until
     * this deadline and reports a deadline message instead of surfacing as an unrelated failure.
     */
    private static final long CHECKPOINT_METADATA_TIMEOUT_SECONDS = 60;

    @Test
    public void testRestoreResumesSourceInsteadOfReplayingTheSplit() throws Exception {
        String testCaseName = "testRestoreResumesSourceInsteadOfReplayingTheSplit";
        String testClusterName = "BatchSavepointRestoreCheckpointDisabledIT_" + testCaseName;

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy originalJob = null;
        ClientJobProxy restoredJob = null;

        SeaTunnelConfig masterConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig jobSeaTunnelConfig = getSeaTunnelConfig(testClusterName);
        // A per-invocation directory keeps simultaneous or interrupted runs from deleting each
        // other's output and generated config.
        Path invocationDir = Files.createTempDirectory("batch-savepoint-" + testCaseName + "-");
        Path outputDir = invocationDir.resolve("sink-output");
        // The source gate stays closed until the savepoint the restore has to honour is persisted,
        // so the parked readers cannot advance past the parked offset before that.
        Path resumeFile = invocationDir.resolve("resume-source-gate");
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
            String confPath = createJobConfig(testCaseName, outputDir, resumeFile);
            Assertions.assertFalse(
                    Files.exists(resumeFile),
                    "The source gate must be closed before the savepoint, but "
                            + resumeFile
                            + " already exists");

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(confPath, jobConfig, jobSeaTunnelConfig);
            originalJob = jobExecutionEnv.execute();
            long jobId = originalJob.getJobId();
            awaitJobStatus(
                    originalJob,
                    JobStatus.RUNNING,
                    JOB_RUNNING_TIMEOUT_SECONDS,
                    "the original job to start");

            // Controlled partial-progress precondition. The fixture source emits one poll of
            // PARKED_ROW_NUM offsets and then parks on its gate, so the sink snapshot is a stable,
            // exact prefix of the split rather than a snapshot of a job that may be finishing.
            awaitSinkOffsets(
                    outputDir,
                    expectedOffsets(0L, PARKED_ROW_NUM),
                    "while the source is parked mid-split");

            // Checkpointing is disabled for this BATCH job: the parked job has no periodic
            // checkpoint at all.
            assertNoPeriodicCheckpoint(jobClient, jobId, "while the original job is parked");

            // The reader is parked at a non-terminal offset, so the stop-with-savepoint request
            // cannot race the source: the savepoint either persists exactly [0, PARKED_ROW_NUM) or
            // the bounded status wait below reports why it did not.
            jobClient.savePointJob(jobId);
            awaitJobStatus(
                    originalJob,
                    JobStatus.SAVEPOINT_DONE,
                    SAVEPOINT_TIMEOUT_SECONDS,
                    "the stop-with-savepoint request of the parked job");

            List<JobPipelineCheckpointData> savepoints =
                    awaitSavepointData(jobClient, jobId, "after the stop-with-savepoint request");
            savepoints.forEach(
                    savepointData ->
                            Assertions.assertEquals(
                                    CheckpointType.SAVEPOINT_TYPE,
                                    savepointData.getCheckpointType(),
                                    "Unexpected checkpoint type: " + savepointData));
            // Repeated after the savepoint: the engine-level interval is short enough that a job
            // which inherited it instead of disabling checkpointing would have stored a periodic
            // checkpoint by now, so the precondition above cannot pass silently on such a job.
            assertNoPeriodicCheckpoint(jobClient, jobId, "by the time the savepoint was stored");

            // The gate stayed closed for the whole savepoint window, so the savepoint was taken on
            // a parked, non-terminal split and the original run cannot have consumed the whole
            // range.
            Map<String, List<Long>> filesBeforeRestore = readSinkOffsets(outputDir);
            assertExactOffsets(
                    flatten(filesBeforeRestore),
                    expectedOffsets(0L, PARKED_ROW_NUM),
                    "written by the original run, which is parked mid-split");

            // The savepoint is persisted, so releasing the gate now cannot change the committed
            // prefix asserted above: the original job has ended and its readers are parked. The
            // restored reader resumes from the saved offset and never parks again because the gate
            // is open from here on.
            Files.write(resumeFile, new byte[0]);

            JobConfig restoreJobConfig = new JobConfig();
            restoreJobConfig.setName(testCaseName + "_restore");
            restoredJob =
                    engineClient
                            .restoreExecutionContext(
                                    confPath, restoreJobConfig, jobSeaTunnelConfig, jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId,
                    restoredJob.getJobId(),
                    "A savepoint restore must keep the source job id");

            awaitJobStatus(
                    restoredJob,
                    JobStatus.FINISHED,
                    JOB_COMPLETE_TIMEOUT_SECONDS,
                    "the restored BATCH job to drain the remaining offsets");

            Map<String, List<Long>> filesAfterRestore = readSinkOffsets(outputDir);
            Map<String, List<Long>> restoredFiles = new HashMap<>(filesAfterRestore);
            restoredFiles.keySet().removeAll(filesBeforeRestore.keySet());
            List<Long> restoredOffsets = flatten(restoredFiles);
            List<Long> allOffsets = flatten(filesAfterRestore);

            log.info(
                    "Original run wrote {} rows, restored run wrote {} rows (job {})",
                    flatten(filesBeforeRestore).size(),
                    restoredOffsets.size(),
                    jobId);

            // The savepoint is taken at a record boundary and the sink writes every row before the
            // split offset advances, so the restored incarnation must resume exactly where the
            // original one parked: a smaller range means lost rows, a wider one means the restored
            // reader replayed data the savepoint had already covered.
            assertExactOffsets(
                    restoredOffsets,
                    expectedOffsets(PARKED_ROW_NUM, TEST_ROW_NUM),
                    "written by the restored run");
            // Together the two incarnations cover the split exactly once.
            assertExactOffsets(
                    allOffsets,
                    expectedOffsets(0L, TEST_ROW_NUM),
                    "written by the two incarnations together");

            // The savepoint is the only recovery point of this job and must survive the restore.
            Assertions.assertFalse(
                    awaitSavepointData(jobClient, jobId, "after the restore").isEmpty(),
                    "The restored job must not delete the savepoint it was restored from");
        } finally {
            cancelQuietly(restoredJob);
            cancelQuietly(originalJob);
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

    private static String createJobConfig(
            @NonNull String testCaseName, @NonNull Path outputDir, @NonNull Path resumeFile)
            throws IOException {
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_OUTPUT_PATH, outputDir.toString());
        valueMap.put(DYNAMIC_ROW_NUM, String.valueOf(TEST_ROW_NUM));
        valueMap.put(DYNAMIC_PARKED_ROW_NUM, String.valueOf(PARKED_ROW_NUM));
        valueMap.put(DYNAMIC_RESUME_FILE, resumeFile.toString());
        valueMap.put(DYNAMIC_TEST_PARALLELISM, String.valueOf(TEST_PARALLELISM));

        String targetConfigFilePath =
                outputDir.getParent().resolve(testCaseName + ".conf").toString();
        TestUtils.createTestConfigFileFromTemplate(
                TEST_TEMPLATE_FILE_NAME, valueMap, targetConfigFilePath);
        return targetConfigFilePath;
    }

    /**
     * Waits for {@code expected} within the given budget.
     *
     * <p>The wait fails as soon as the job reaches another end state, so a wrong terminal status is
     * reported immediately with that status instead of after the whole budget.
     */
    private static void awaitJobStatus(
            @NonNull ClientJobProxy jobProxy,
            @NonNull JobStatus expected,
            long timeoutSeconds,
            @NonNull String phase) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobStatus status = jobProxy.getJobStatus();
                            if (status != null && status.isEndState() && status != expected) {
                                throw new IllegalStateException(
                                        "The job reached "
                                                + status
                                                + " while waiting for "
                                                + expected
                                                + " to arrive ("
                                                + phase
                                                + ")");
                            }
                            Assertions.assertEquals(
                                    expected,
                                    status,
                                    "Waiting for job status "
                                            + expected
                                            + " ("
                                            + phase
                                            + "), current status "
                                            + status);
                        });
    }

    /**
     * Waits until the sink holds exactly {@code expected}.
     *
     * <p>When the fixture gate is closed the expected snapshot is already reached and stays stable,
     * so a timeout means the parked precondition could not be established, never that the test was
     * too slow to interrupt a running job.
     */
    private static void awaitSinkOffsets(
            @NonNull Path outputDir, @NonNull Set<Long> expected, @NonNull String phase)
            throws IOException {
        Awaitility.await()
                .atMost(SAVEPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertExactOffsets(
                                        flatten(readSinkOffsets(outputDir)), expected, phase));
    }

    /**
     * Asserts that one sink snapshot is exactly {@code expected}: no missing offset, no duplicate
     * and no offset outside the expected range.
     *
     * <p>It is shared by the snapshot taken while the source is parked, the snapshot of the
     * restored incarnation and the snapshot of both incarnations, so a replay neither hides inside
     * the total count nor escapes the final check.
     */
    private static void assertExactOffsets(
            @NonNull List<Long> actual, @NonNull Set<Long> expected, @NonNull String phase) {
        Set<Long> distinct = new HashSet<>(actual);
        Assertions.assertEquals(
                expected.size(),
                actual.size(),
                "The sink must hold exactly "
                        + expected.size()
                        + " rows "
                        + phase
                        + ", but it holds "
                        + actual.size()
                        + " ("
                        + summarize(actual)
                        + ")");
        Assertions.assertEquals(
                actual.size(),
                distinct.size(),
                "The sink holds duplicated rows "
                        + phase
                        + ", so a row was written more than once: "
                        + duplicates(actual));
        Set<Long> missing = new HashSet<>(expected);
        missing.removeAll(distinct);
        Set<Long> unexpected = new HashSet<>(distinct);
        unexpected.removeAll(expected);
        Assertions.assertTrue(
                missing.isEmpty() && unexpected.isEmpty(),
                "The rows "
                        + phase
                        + " are not the expected offset range: missing "
                        + summarize(missing)
                        + ", unexpected "
                        + summarize(unexpected));
    }

    /** Offsets {@code [from, to)} the fixture source produces. */
    private static Set<Long> expectedOffsets(long from, long to) {
        Set<Long> offsets = new HashSet<>();
        for (long offset = from; offset < to; offset++) {
            offsets.add(offset);
        }
        return offsets;
    }

    /**
     * Asserts that the job stored no periodic checkpoint entry.
     *
     * @param when short description of the point in the test, used in the failure message
     */
    private static void assertNoPeriodicCheckpoint(
            @NonNull JobClient jobClient, long jobId, @NonNull String when) {
        List<JobPipelineCheckpointData> checkpoints =
                awaitCheckpointData(jobClient, jobId, RestoreMode.CHECKPOINT, when);
        Assertions.assertTrue(
                checkpoints.stream()
                        .noneMatch(
                                data ->
                                        data.getCheckpointType() == CheckpointType.CHECKPOINT_TYPE
                                                || data.getCheckpointType()
                                                        == CheckpointType.COMPLETED_POINT_TYPE),
                "A BATCH job without env.checkpoint.interval must not complete periodic checkpoints "
                        + when);
    }

    /**
     * Reads the checkpoint metadata of one restore mode under {@link
     * #CHECKPOINT_METADATA_TIMEOUT_SECONDS}.
     *
     * <p>A direct metadata request is an unbounded round trip to the engine, and the assertions
     * built on it read as "no / some checkpoint exists" rather than "the request finished". The
     * deadline keeps a slow or failing read from turning into an unrelated assertion failure and
     * makes the retried read, not the wait, the thing that is reported.
     */
    private static List<JobPipelineCheckpointData> awaitCheckpointData(
            @NonNull JobClient jobClient,
            long jobId,
            @NonNull RestoreMode mode,
            @NonNull String when) {
        AtomicReference<List<JobPipelineCheckpointData>> latest = new AtomicReference<>();
        Awaitility.await()
                .atMost(CHECKPOINT_METADATA_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<JobPipelineCheckpointData> data =
                                    jobClient.getCheckpointData(jobId, mode);
                            Assertions.assertNotNull(
                                    data,
                                    "The engine answered no "
                                            + mode
                                            + " checkpoint metadata for job "
                                            + jobId
                                            + " "
                                            + when);
                            latest.set(data);
                        });
        return latest.get();
    }

    /**
     * Waits until at least one savepoint is readable for the job, under the same metadata deadline.
     */
    private static List<JobPipelineCheckpointData> awaitSavepointData(
            @NonNull JobClient jobClient, long jobId, @NonNull String when) {
        AtomicReference<List<JobPipelineCheckpointData>> latest = new AtomicReference<>();
        Awaitility.await()
                .atMost(CHECKPOINT_METADATA_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<JobPipelineCheckpointData> data =
                                    jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT);
                            Assertions.assertFalse(
                                    data.isEmpty(),
                                    "The stop-with-savepoint request must store a readable"
                                            + " savepoint "
                                            + when
                                            + ", but job "
                                            + jobId
                                            + " has no savepoint");
                            latest.set(data);
                        });
        return latest.get();
    }

    /**
     * Reads the sink output as one offset list per writer file. Every writer instance owns a file,
     * so the file set identifies the job incarnation that wrote it.
     */
    private static Map<String, List<Long>> readSinkOffsets(@NonNull Path outputDir)
            throws IOException {
        if (!Files.isDirectory(outputDir)) {
            return Collections.emptyMap();
        }
        Map<String, List<Long>> offsetsByFile = new HashMap<>();
        try (Stream<Path> files = Files.list(outputDir)) {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                List<Long> offsets = new ArrayList<>();
                for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                    String trimmed = line.trim();
                    if (!trimmed.isEmpty()) {
                        offsets.add(Long.parseLong(trimmed));
                    }
                }
                offsetsByFile.put(file.getFileName().toString(), offsets);
            }
        }
        return offsetsByFile;
    }

    private static List<Long> flatten(@NonNull Map<String, List<Long>> offsetsByFile) {
        return offsetsByFile.values().stream().flatMap(List::stream).collect(Collectors.toList());
    }

    private static List<Long> duplicates(@NonNull List<Long> offsets) {
        return offsets.stream()
                .collect(Collectors.groupingBy(offset -> offset, Collectors.counting()))
                .entrySet()
                .stream()
                .filter(entry -> entry.getValue() > 1)
                .map(Map.Entry::getKey)
                .sorted()
                .collect(Collectors.toList());
    }

    private static String summarize(@NonNull Iterable<Long> offsets) {
        List<Long> sorted = new ArrayList<>();
        offsets.forEach(sorted::add);
        if (sorted.isEmpty()) {
            return "no offsets";
        }
        Collections.sort(sorted);
        return "min="
                + sorted.get(0)
                + ", max="
                + sorted.get(sorted.size() - 1)
                + ", count="
                + sorted.size();
    }

    private static void cancelQuietly(ClientJobProxy jobProxy) {
        if (jobProxy == null) {
            return;
        }
        try {
            JobStatus status = jobProxy.getJobStatus();
            if (status != null && !status.isEndState()) {
                jobProxy.cancelJob();
            }
        } catch (Exception e) {
            log.warn("Failed to cancel the test job: {}", e.getMessage());
        }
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
}
