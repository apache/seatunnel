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

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * End-to-end regression coverage for LocalFile sink staging cleanup on normal Zeta cancellation
 * (see #14362).
 */
@Slf4j
public class LocalFileCancelStagingCleanupIT {

    private static final int FIXED_SLOTS = 12;
    private static final int[] BATCH_ROW_COUNTS = {43_500, 41_811, 47_121, 33_201};
    private static final long MIN_STAGED_BYTES_BEFORE_CANCEL = 16_000L;

    @TempDir Path tempDir;

    @Test
    public void testCancelLocalFileBatchJobsBeforeFirstCommitCleansStagingFilesAndReleasesSlots()
            throws Exception {
        String clusterName = "LocalFileCancelStagingCleanupIT_batch_" + System.currentTimeMillis();
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        try {
            SeaTunnelConfig seaTunnelConfig = createFixedSlotConfig(clusterName, null);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            NodeEngineImpl nodeEngine = node.node.nodeEngine;
            Address workerAddress = node.node.address;
            SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            Awaitility.await().atMost(60, TimeUnit.SECONDS).until(server::isCoordinatorActive);
            CoordinatorService coordinatorService = server.getCoordinatorService();
            ResourceManager resourceManager = coordinatorService.getResourceManager();

            awaitUnassignedSlots(resourceManager, workerAddress, FIXED_SLOTS);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            engineClient = new SeaTunnelClient(clientConfig);

            List<Path> inputDirs = new ArrayList<>();
            List<Path> outputDirs = new ArrayList<>();
            List<Path> stagingDirs = new ArrayList<>();
            List<ClientJobProxy> jobProxies = new ArrayList<>();

            for (int i = 0; i < BATCH_ROW_COUNTS.length; i++) {
                Path jobRoot = tempDir.resolve("job-" + i);
                Path inputDir = jobRoot.resolve("input");
                Path outputDir = jobRoot.resolve("output");
                Path stagingDir = jobRoot.resolve("staging");
                Files.createDirectories(inputDir);
                Files.createDirectories(outputDir);
                Files.createDirectories(stagingDir);
                writeIntegerInputFile(inputDir.resolve("data.txt"), BATCH_ROW_COUNTS[i]);

                Path confFile = jobRoot.resolve("job.conf");
                Files.write(
                        confFile,
                        buildBatchLocalFileConfig(inputDir, outputDir, stagingDir)
                                .getBytes(StandardCharsets.UTF_8));

                JobConfig jobConfig = new JobConfig();
                jobConfig.setName("localfile-cancel-repro-" + i);
                ClientJobExecutionEnvironment env =
                        engineClient.createExecutionContext(
                                confFile.toString(), jobConfig, seaTunnelConfig);
                jobProxies.add(env.execute());
                inputDirs.add(inputDir);
                outputDirs.add(outputDir);
                stagingDirs.add(stagingDir);
            }

            // Wait until all four jobs are RUNNING and each has staged > 16,000 bytes before first
            // commit.
            for (int i = 0; i < BATCH_ROW_COUNTS.length; i++) {
                final int idx = i;
                ClientJobProxy proxy = jobProxies.get(idx);
                Awaitility.await()
                        .atMost(60, TimeUnit.SECONDS)
                        .pollInterval(100, TimeUnit.MILLISECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                JobStatus.RUNNING,
                                                coordinatorService.getJobStatus(proxy.getJobId()),
                                                "job " + idx + " should reach RUNNING"));
                Awaitility.await()
                        .atMost(60, TimeUnit.SECONDS)
                        .pollInterval(100, TimeUnit.MILLISECONDS)
                        .untilAsserted(
                                () -> {
                                    long stagedBytes = totalFileBytes(stagingDirs.get(idx));
                                    Assertions.assertTrue(
                                            stagedBytes > MIN_STAGED_BYTES_BEFORE_CANCEL,
                                            "job "
                                                    + idx
                                                    + " should stage more than "
                                                    + MIN_STAGED_BYTES_BEFORE_CANCEL
                                                    + " bytes before cancellation, saw "
                                                    + stagedBytes);
                                });
                Assertions.assertEquals(
                        0L,
                        countPublishedRows(outputDirs.get(idx)),
                        "job " + idx + " must not have published rows before cancellation");
            }

            // Cancel the first three jobs and wait for CANCELED.
            for (int i = 0; i < 3; i++) {
                jobProxies.get(i).cancelJob();
            }
            for (int i = 0; i < 3; i++) {
                final int idx = i;
                ClientJobProxy proxy = jobProxies.get(idx);
                Awaitility.await()
                        .atMost(60, TimeUnit.SECONDS)
                        .pollInterval(100, TimeUnit.MILLISECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                JobStatus.CANCELED,
                                                coordinatorService.getJobStatus(proxy.getJobId()),
                                                "canceled job " + idx + " must reach CANCELED"));
            }

            // Allow the fourth control job to finish normally.
            ClientJobProxy controlJob = jobProxies.get(3);
            Awaitility.await()
                    .atMost(90, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.FINISHED,
                                            coordinatorService.getJobStatus(controlJob.getJobId()),
                                            "control job must finish normally"));

            awaitUnassignedSlots(resourceManager, workerAddress, FIXED_SLOTS);

            // Assert canceled jobs left zero staging files/bytes and published zero rows.
            for (int i = 0; i < 3; i++) {
                List<Path> remainingFiles = listRegularFiles(stagingDirs.get(i));
                Assertions.assertEquals(
                        Collections.emptyList(),
                        remainingFiles,
                        "canceled job "
                                + i
                                + " must not leave staging files under tmp_path: "
                                + remainingFiles);
                Assertions.assertEquals(
                        0L,
                        totalFileBytes(stagingDirs.get(i)),
                        "canceled job " + i + " must leave 0 bytes under tmp_path");
                Assertions.assertEquals(
                        0L,
                        countPublishedRows(outputDirs.get(i)),
                        "canceled job " + i + " must not publish any output rows");
            }

            // Assert control job published all rows cleanly and left no staging files.
            Assertions.assertEquals(
                    BATCH_ROW_COUNTS[3],
                    countPublishedRows(outputDirs.get(3)),
                    "control job must publish all expected rows");
            Assertions.assertEquals(
                    Collections.emptyList(),
                    listRegularFiles(stagingDirs.get(3)),
                    "control job must leave no staging files after commit");
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
        }
    }

    @Test
    public void testCancelAfterCheckpointPreservesCheckpointedDataAndRestoresExpectedRows()
            throws Exception {
        String clusterName =
                "LocalFileCancelStagingCleanupIT_restore_" + System.currentTimeMillis();
        Path checkpointRoot = tempDir.resolve("checkpoints");
        Path outputDir = tempDir.resolve("restore-output");
        Path stagingDir = tempDir.resolve("restore-staging");
        Files.createDirectories(checkpointRoot);
        Files.createDirectories(outputDir);
        Files.createDirectories(stagingDir);

        int totalRows = 300;
        Path initialConf = tempDir.resolve("stream_initial.conf");
        Files.write(
                initialConf,
                buildStreamingRestoreConfig(outputDir, stagingDir, totalRows, 1000L, 40L, 2)
                        .getBytes(StandardCharsets.UTF_8));
        // After restore, use a fast emit interval so the remaining rows complete promptly.
        Path restoreConf = tempDir.resolve("stream_restore.conf");
        Files.write(
                restoreConf,
                buildStreamingRestoreConfig(outputDir, stagingDir, totalRows, 1000L, 5L, 20)
                        .getBytes(StandardCharsets.UTF_8));

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        try {
            SeaTunnelConfig seaTunnelConfig = createFixedSlotConfig(clusterName, checkpointRoot);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            NodeEngineImpl nodeEngine = node.node.nodeEngine;
            Address workerAddress = node.node.address;
            SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            Awaitility.await().atMost(60, TimeUnit.SECONDS).until(server::isCoordinatorActive);
            CoordinatorService coordinatorService = server.getCoordinatorService();
            ResourceManager resourceManager = coordinatorService.getResourceManager();

            awaitUnassignedSlots(resourceManager, workerAddress, FIXED_SLOTS);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.getJobClient();

            JobConfig initialJobConfig = new JobConfig();
            initialJobConfig.setName("localfile-cancel-restore-initial");
            ClientJobProxy initialJob =
                    engineClient
                            .createExecutionContext(
                                    initialConf.toString(), initialJobConfig, seaTunnelConfig)
                            .execute();
            long initialJobId = initialJob.getJobId();

            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING,
                                            coordinatorService.getJobStatus(initialJobId)));

            // Wait for at least one completed checkpoint (committed to outputDir) and for
            // subsequent uncommitted data to be staged in the next active transaction before
            // cancelling.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                List<JobPipelineCheckpointData> checkpoints =
                                        jobClient.getCheckpointData(
                                                initialJobId, RestoreMode.CHECKPOINT);
                                Assertions.assertFalse(
                                        checkpoints.isEmpty(),
                                        "at least one checkpoint should complete");
                                Assertions.assertTrue(
                                        countPublishedRows(outputDir) > 0,
                                        "completed checkpoint should have published rows");
                                Assertions.assertFalse(
                                        listRegularFiles(stagingDir).isEmpty(),
                                        "active post-checkpoint transaction should have staged files");
                            });

            initialJob.cancelJob();
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED,
                                            coordinatorService.getJobStatus(initialJobId)));
            awaitUnassignedSlots(resourceManager, workerAddress, FIXED_SLOTS);

            // Uncommitted staging files from the canceled active transaction must be discarded.
            Assertions.assertEquals(
                    Collections.emptyList(),
                    listRegularFiles(stagingDir),
                    "active uncommitted staging files after the completed checkpoint must be cleaned");

            // Restore from the retained checkpoint and finish reading all 300 rows.
            long restoredJobId = jobClient.getNewJobId();
            JobConfig restoredJobConfig = new JobConfig();
            restoredJobConfig.setName("localfile-cancel-restore-resumed");
            ClientJobProxy restoredJob =
                    engineClient
                            .restoreFromCheckpointExecutionContext(
                                    restoreConf.toString(),
                                    Collections.emptyList(),
                                    restoredJobConfig,
                                    seaTunnelConfig,
                                    initialJobId,
                                    restoredJobId)
                            .execute();

            Awaitility.await()
                    .atMost(90, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.FINISHED,
                                            coordinatorService.getJobStatus(restoredJob.getJobId()),
                                            "restored job should complete cleanly"));
            awaitUnassignedSlots(resourceManager, workerAddress, FIXED_SLOTS);

            List<String> allLines = readAllPublishedLines(outputDir);
            Set<String> uniqueLines = new HashSet<>(allLines);
            Assertions.assertEquals(
                    totalRows,
                    allLines.size(),
                    "restored output must contain every row without duplicates");
            Assertions.assertEquals(
                    totalRows,
                    uniqueLines.size(),
                    "restored output must contain every distinct sequence row");
            Assertions.assertEquals(
                    Collections.emptyList(),
                    listRegularFiles(stagingDir),
                    "no staging files should remain after restored job finishes");
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
        }
    }

    private static SeaTunnelConfig createFixedSlotConfig(
            String clusterName, Path checkpointStorageRoot) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(FIXED_SLOTS);
        if (checkpointStorageRoot != null) {
            CheckpointStorageConfig storageConfig =
                    seaTunnelConfig.getEngineConfig().getCheckpointConfig().getStorage();
            storageConfig.setStorage("localfile");
            Map<String, String> pluginConfig = new HashMap<>();
            pluginConfig.put("namespace", checkpointStorageRoot.toAbsolutePath().toString());
            storageConfig.setStoragePluginConfig(pluginConfig);
        }
        return seaTunnelConfig;
    }

    private static void awaitUnassignedSlots(
            ResourceManager resourceManager, Address workerAddress, int expectedSlots) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile =
                                    resourceManager.getRegisterWorker().get(workerAddress);
                            Assertions.assertNotNull(profile, "worker should be registered");
                            Assertions.assertEquals(
                                    expectedSlots,
                                    profile.getUnassignedSlots().length,
                                    "all fixed slots should be unassigned");
                        });
    }

    private static void writeIntegerInputFile(Path file, int rowCount) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            for (int i = 0; i < rowCount; i++) {
                writer.write(Integer.toString(i));
                writer.newLine();
            }
        }
    }

    private static String buildBatchLocalFileConfig(
            Path inputDir, Path outputDir, Path stagingDir) {
        return "env {\n"
                + "  job.mode = \"BATCH\"\n"
                + "  parallelism = 1\n"
                + "  read_limit.rows_per_second = 3200\n"
                + "  job.retry.times = 0\n"
                + "}\n"
                + "source {\n"
                + "  LocalFile {\n"
                + "    path = \""
                + escapeHocon(inputDir)
                + "\"\n"
                + "    file_format_type = \"text\"\n"
                + "    schema = { fields { id = \"bigint\" } }\n"
                + "  }\n"
                + "}\n"
                + "sink {\n"
                + "  LocalFile {\n"
                + "    path = \""
                + escapeHocon(outputDir)
                + "\"\n"
                + "    tmp_path = \""
                + escapeHocon(stagingDir)
                + "\"\n"
                + "    file_format_type = \"text\"\n"
                + "    row_delimiter = \"\\n\"\n"
                + "    file_name_expression = \"mix_${transactionId}_${uuid}\"\n"
                + "    is_enable_transaction = true\n"
                + "  }\n"
                + "}\n";
    }

    private static String buildStreamingRestoreConfig(
            Path outputDir,
            Path stagingDir,
            int endOffset,
            long checkpointIntervalMs,
            long emitIntervalMs,
            int recordsPerPoll) {
        return "env {\n"
                + "  parallelism = 1\n"
                + "  job.mode = \"STREAMING\"\n"
                + "  checkpoint.interval = "
                + checkpointIntervalMs
                + "\n"
                + "  checkpoint.retain-after-job-cancelled = true\n"
                + "}\n"
                + "source {\n"
                + "  CheckpointableSequenceSource {\n"
                + "    start_offset = 0\n"
                + "    end_offset = "
                + endOffset
                + "\n"
                + "    split_num = 1\n"
                + "    emit_interval_ms = "
                + emitIntervalMs
                + "\n"
                + "    records_per_poll = "
                + recordsPerPoll
                + "\n"
                + "  }\n"
                + "}\n"
                + "sink {\n"
                + "  LocalFile {\n"
                + "    path = \""
                + escapeHocon(outputDir)
                + "\"\n"
                + "    tmp_path = \""
                + escapeHocon(stagingDir)
                + "\"\n"
                + "    row_delimiter = \"\\n\"\n"
                + "    file_name_expression = \"offset_${transactionId}_${uuid}\"\n"
                + "    file_format_type = \"text\"\n"
                + "    is_enable_transaction = true\n"
                + "  }\n"
                + "}\n";
    }

    private static String escapeHocon(Path path) {
        return path.toAbsolutePath().toString().replace("\\", "\\\\");
    }

    private static List<Path> listRegularFiles(Path root) throws IOException {
        if (!Files.exists(root)) {
            return Collections.emptyList();
        }
        try (Stream<Path> stream = Files.walk(root)) {
            return stream.filter(Files::isRegularFile).collect(Collectors.toList());
        }
    }

    private static long totalFileBytes(Path root) throws IOException {
        long total = 0L;
        for (Path file : listRegularFiles(root)) {
            total += Files.size(file);
        }
        return total;
    }

    private static long countPublishedRows(Path outputDir) throws IOException {
        return readAllPublishedLines(outputDir).size();
    }

    private static List<String> readAllPublishedLines(Path outputDir) throws IOException {
        List<String> lines = new ArrayList<>();
        for (Path file : listRegularFiles(outputDir)) {
            if (file.getFileName().toString().startsWith(".")) {
                continue;
            }
            for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                if (!line.isEmpty()) {
                    lines.add(line);
                }
            }
        }
        return lines;
    }
}
