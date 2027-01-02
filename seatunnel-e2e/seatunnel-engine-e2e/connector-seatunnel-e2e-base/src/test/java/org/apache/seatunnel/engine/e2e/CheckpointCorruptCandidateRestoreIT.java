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
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.corruptcheckpoint.CorruptingCheckpointStorage;
import org.apache.seatunnel.engine.e2e.corruptcheckpoint.CorruptingCheckpointStorageFactory;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Regression guard for the checkpoint candidate selection used by {@link RestoreMode#CHECKPOINT}:
 * one corrupted stored checkpoint payload must not abort the whole restore while older healthy
 * checkpoints still exist, and a restore whose candidates are all corrupted must fail instead of
 * silently starting the job from scratch.
 *
 * <p>A checkpoint write that is interrupted (process crash, disk error, a partially uploaded
 * object) can leave a stored {@link PipelineState} whose envelope and checkpoint id are readable
 * but whose serialized {@code CompletedCheckpoint} payload is truncated. Both restore selection
 * paths read and deserialize every stored candidate for the pipeline: the master-side client
 * selection ({@code CheckpointService#getLatestCheckpointsForRestore}) that the client calls before
 * submitting a restore, and the server-side {@code CheckpointManager} that rebuilds the checkpoint
 * coordinator. A strict {@code map(deserialize)} in either path turns one damaged file into a
 * failed job restore even though the job has several healthy older checkpoints available.
 *
 * <p>The test injects that exact corruption with a test-only storage plugin scoped to the source
 * job id: the {@link PipelineState} envelope stays readable, only the payload is truncated. It then
 * proves, end to end through the real client restore API, that
 *
 * <ul>
 *   <li>the client-selected checkpoint skips the corrupted newest ids and is the newest healthy id;
 *   <li>the restored job reaches RUNNING and continues its checkpoint id sequence from the healthy
 *       checkpoint (its first own checkpoint is {@code healthy + 1}), so the server-side selection
 *       used the same candidate;
 *   <li>when every candidate of the source pipeline is corrupted the restore request fails with an
 *       explicit error and no job is submitted, instead of running from scratch with no state.
 * </ul>
 */
@Slf4j
public class CheckpointCorruptCandidateRestoreIT {

    private static final String CONF_FILE =
            "checkpoint-corrupt-fallback/stream_fake_to_console_corrupt_checkpoint.conf";

    /** Single pipeline of the fixture job. */
    private static final int PIPELINE_ID = 1;

    /** First source checkpoint id whose payload the storage corrupts. */
    private static final long FIRST_CORRUPTED_CHECKPOINT_ID = 3L;

    private static final long STATE_TIMEOUT_SECONDS = 120;

    private static final long CLEANUP_TIMEOUT_SECONDS = 60;

    private final List<ClientJobProxy> jobs = new ArrayList<>();

    private HazelcastInstanceImpl node;
    private SeaTunnelClient engineClient;
    private JobClient jobClient;
    private CoordinatorService coordinatorService;
    private SeaTunnelServer seaTunnelServer;
    private CheckpointMonitorService checkpointMonitor;
    private CorruptingCheckpointStorage checkpointStorage;
    private SeaTunnelConfig seaTunnelConfig;
    private Path checkpointNamespace;

    @BeforeEach
    public void startCluster() throws Exception {
        CorruptingCheckpointStorage.reset();
        checkpointNamespace = Files.createTempDirectory("zeta-checkpoint-corrupt-fallback-");
        String clusterName = "CheckpointCorruptCandidateRestoreIT_" + System.nanoTime();

        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        CheckpointStorageConfig storageConfig =
                seaTunnelConfig.getEngineConfig().getCheckpointConfig().getStorage();
        storageConfig.setStorage(CorruptingCheckpointStorageFactory.IDENTIFIER);
        storageConfig.getStoragePluginConfig().put("namespace", checkpointNamespace.toString());
        // Keep every checkpoint of the source job: retention-based deletion would remove the
        // healthy older candidates the restore is supposed to fall back to.
        storageConfig.setMaxRetainedCheckpoints(50);

        node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
        seaTunnelServer = node.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
        coordinatorService = seaTunnelServer.getCoordinatorService();
        checkpointMonitor = seaTunnelServer.getCheckpointMonitorService();
        checkpointStorage =
                (CorruptingCheckpointStorage)
                        seaTunnelServer.getCheckpointService().getCheckpointStorage();

        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(clusterName);
        engineClient = new SeaTunnelClient(clientConfig);
        jobClient = engineClient.createJobClient();
    }

    @AfterEach
    public void stopCluster() {
        try {
            for (ClientJobProxy job : jobs) {
                cancelJobBounded(job);
            }
        } finally {
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } catch (Throwable e) {
                log.warn("Failed to close the engine client during cleanup", e);
            } finally {
                try {
                    if (node != null) {
                        node.shutdown();
                    }
                } catch (Throwable e) {
                    log.warn("Failed to shut down the member during cleanup", e);
                } finally {
                    deleteRecursively(checkpointNamespace);
                    CorruptingCheckpointStorage.reset();
                    jobs.clear();
                }
            }
        }
    }

    @Test
    public void testRestoreFallsBackToOlderHealthyCheckpoint() throws Exception {
        long sourceJobId = jobClient.getNewJobId();
        CorruptingCheckpointStorage.corruptCheckpointsOf(
                sourceJobId, FIRST_CORRUPTED_CHECKPOINT_ID);

        ClientJobProxy sourceJob = submitJob(sourceJobId, "checkpoint-corrupt-fallback-source");
        Assertions.assertEquals(sourceJobId, sourceJob.getJobId());
        awaitJobStatus(sourceJobId, JobStatus.RUNNING);

        // Checkpoints 1 and 2 are healthy; every following checkpoint payload is truncated.
        awaitCompletedCheckpointsAtLeast(sourceJobId, 4);
        awaitStoredCheckpointIds(sourceJobId, 1L, 2L);
        Assertions.assertTrue(
                CorruptingCheckpointStorage.corruptedCheckpointIds()
                        .containsAll(Arrays.asList(3L, 4L)),
                "the storage must have corrupted the newest completed checkpoints, corrupted="
                        + CorruptingCheckpointStorage.corruptedCheckpointIds());

        cancelJobBounded(sourceJob);
        awaitJobStatus(sourceJobId, JobStatus.CANCELED);
        jobs.remove(sourceJob);

        // The fixture keeps the source job's checkpoint data after the cancel, so the corrupted
        // files are still candidates for the restore.
        Set<Long> retainedIds = storedCheckpointIds(sourceJobId);
        Assertions.assertTrue(
                retainedIds.containsAll(Arrays.asList(1L, 2L, 3L, 4L)),
                "cancelling must retain the source job's checkpoint files, retained="
                        + retainedIds);

        CorruptingCheckpointStorage.stopCorrupting();

        // Path 1: the master-side selection used by the client before it submits the restore must
        // skip checkpoints 3 and 4 and expose checkpoint 2 as the candidate.
        List<JobPipelineCheckpointData> selectable = selectableCheckpoint(sourceJobId);
        Assertions.assertEquals(1, selectable.size(), "selectable checkpoints: " + selectable);
        Assertions.assertEquals(
                2L,
                selectable.get(0).getCheckpointId(),
                "the client must restore from the newest healthy checkpoint: " + selectable);
        Assertions.assertEquals(
                CheckpointType.CHECKPOINT_TYPE,
                selectable.get(0).getCheckpointType(),
                "the fallback must keep the restore-eligible checkpoint type");

        // Path 2: the restored job rebuilds its checkpoint coordinator on the server from the same
        // candidate. Its first own checkpoint therefore continues at 3, not at 5.
        long restoreJobId = jobClient.getNewJobId();
        JobConfig restoreConfig = new JobConfig();
        restoreConfig.setName("checkpoint-corrupt-fallback-restore");
        ClientJobProxy restoredJob =
                engineClient
                        .restoreFromCheckpointExecutionContext(
                                TestUtils.getResource(CONF_FILE),
                                null,
                                restoreConfig,
                                seaTunnelConfig,
                                sourceJobId,
                                restoreJobId)
                        .execute();
        jobs.add(restoredJob);
        Assertions.assertEquals(restoreJobId, restoredJob.getJobId());
        awaitJobStatus(restoreJobId, JobStatus.RUNNING);

        awaitCompletedCheckpointsAtLeast(restoreJobId, 1);
        Set<Long> restoredIds = storedCheckpointIds(restoreJobId);
        Assertions.assertFalse(restoredIds.isEmpty(), "the restored job must persist checkpoints");
        Assertions.assertEquals(
                3L,
                Collections.min(restoredIds),
                "the restored pipeline must continue from healthy checkpoint 2, restored ids="
                        + restoredIds);
        // The corrupted source ids 3 and 4 must not have been reused as restored state.
        awaitCompletedCheckpointsAtLeast(restoreJobId, 2);

        cancelJobBounded(restoredJob);
        awaitJobStatus(restoreJobId, JobStatus.CANCELED);
        jobs.remove(restoredJob);
    }

    @Test
    public void testRestoreFailsWhenEveryCheckpointCandidateIsCorrupted() throws Exception {
        long sourceJobId = jobClient.getNewJobId();
        CorruptingCheckpointStorage.corruptCheckpointsOf(sourceJobId, 1L);

        ClientJobProxy sourceJob = submitJob(sourceJobId, "checkpoint-corrupt-fallback-all");
        awaitJobStatus(sourceJobId, JobStatus.RUNNING);
        awaitCompletedCheckpointsAtLeast(sourceJobId, 2);
        Assertions.assertTrue(
                CorruptingCheckpointStorage.corruptedCheckpointIds().size() >= 2,
                "every candidate must be corrupted, corrupted="
                        + CorruptingCheckpointStorage.corruptedCheckpointIds());

        cancelJobBounded(sourceJob);
        awaitJobStatus(sourceJobId, JobStatus.CANCELED);
        jobs.remove(sourceJob);
        CorruptingCheckpointStorage.stopCorrupting();

        long restoreJobId = jobClient.getNewJobId();
        JobConfig restoreConfig = new JobConfig();
        restoreConfig.setName("checkpoint-corrupt-fallback-all-restore");

        // The restore request must fail with the explicit "no healthy checkpoint" contract. Without
        // that guard the engine would silently submit the job with no restored state and run it
        // from the source's initial position.
        Throwable failure =
                Assertions.assertThrows(
                        Throwable.class,
                        () ->
                                engineClient
                                        .restoreFromCheckpointExecutionContext(
                                                TestUtils.getResource(CONF_FILE),
                                                null,
                                                restoreConfig,
                                                seaTunnelConfig,
                                                sourceJobId,
                                                restoreJobId)
                                        .execute());
        String message = messages(failure);
        Assertions.assertTrue(
                message.contains("no healthy checkpoint is available"),
                "the restore must be rejected with an explicit diagnostic, was: " + message);
        Assertions.assertTrue(
                message.contains(String.valueOf(sourceJobId)),
                "the diagnostic must name the source job, was: " + message);

        // No job may have been submitted for the failed restore request.
        Assertions.assertNull(
                coordinatorService.getJobMaster(restoreJobId),
                "a rejected restore must not leave a running job master");
        JobStatus restoreStatus = coordinatorService.getJobStatus(restoreJobId);
        Assertions.assertTrue(
                restoreStatus == null || restoreStatus == JobStatus.UNKNOWABLE,
                "a rejected restore must not start the job, status=" + restoreStatus);
        Assertions.assertTrue(
                storedCheckpointIds(restoreJobId).isEmpty(),
                "a rejected restore must not write checkpoints for the new job id");
        Assertions.assertEquals(
                0,
                seaTunnelServer.getSlotService().getWorkerProfile().getAssignedSlots().length,
                "a rejected restore must not acquire slots");
    }

    private ClientJobProxy submitJob(long jobId, String name) throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(name);
        ClientJobExecutionEnvironment executionEnvironment =
                engineClient.createExecutionContext(
                        TestUtils.getResource(CONF_FILE), null, jobConfig, seaTunnelConfig, jobId);
        ClientJobProxy job = executionEnvironment.execute();
        jobs.add(job);
        return job;
    }

    private List<JobPipelineCheckpointData> selectableCheckpoint(long jobId) {
        // The source job is already canceled, so storage is quiescent and a single selection is
        // stable. Calling it once keeps a corrupted candidate from hiding behind a polling
        // timeout: the restore selection must either skip the damaged payloads or fail immediately.
        List<JobPipelineCheckpointData> selectable;
        try {
            selectable = jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT);
        } catch (Throwable failure) {
            return Assertions.fail(
                    "the client could not select a checkpoint of job "
                            + jobId
                            + ", so the corrupted candidate still aborts the restore: "
                            + messages(failure),
                    failure);
        }
        Assertions.assertEquals(1, selectable.size(), "selectable checkpoints: " + selectable);
        return selectable;
    }

    private void awaitCompletedCheckpointsAtLeast(long jobId, int expected) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        completedCheckpointIds(jobId).size() >= expected,
                                        "job "
                                                + jobId
                                                + " completed "
                                                + completedCheckpointIds(jobId).size()
                                                + " checkpoints, expected at least "
                                                + expected));
    }

    private List<Long> completedCheckpointIds(long jobId) {
        return checkpointMonitor
                .getHistory(jobId, PIPELINE_ID, Integer.MAX_VALUE, CheckpointStatus.COMPLETED)
                .stream()
                .map(entry -> entry.getCheckpointInfo().getCheckpointId())
                .collect(Collectors.toList());
    }

    private void awaitStoredCheckpointIds(long jobId, Long... expected) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        storedCheckpointIds(jobId)
                                                .containsAll(Arrays.asList(expected)),
                                        "job "
                                                + jobId
                                                + " must have stored checkpoint ids "
                                                + Arrays.asList(expected)
                                                + ", stored="
                                                + storedCheckpointIds(jobId)));
    }

    private Set<Long> storedCheckpointIds(long jobId) {
        try {
            return checkpointStorage.getAllCheckpoints(String.valueOf(jobId)).stream()
                    .map(PipelineState::getCheckpointId)
                    .collect(Collectors.toCollection(LinkedHashSet::new));
        } catch (CheckpointStorageException e) {
            return Assertions.fail("Failed to list checkpoints of job " + jobId, e);
        }
    }

    private void awaitJobStatus(long jobId, JobStatus expected) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        coordinatorService.getJobStatus(jobId),
                                        "status of job " + jobId));
    }

    private boolean cancelJobBounded(ClientJobProxy job) {
        if (job == null) {
            return true;
        }
        ExecutorService executor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, "checkpoint-corrupt-fallback-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            executor.submit(job::cancelJob).get(CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return true;
        } catch (TimeoutException e) {
            log.warn("The job cancel request did not complete within {}s", CLEANUP_TIMEOUT_SECONDS);
            return false;
        } catch (ExecutionException e) {
            log.warn("The job cancel request failed", e.getCause());
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for the job cancel request", e);
            return false;
        } finally {
            executor.shutdownNow();
        }
    }

    private static String messages(Throwable failure) {
        StringBuilder messages = new StringBuilder();
        Throwable current = failure;
        while (current != null) {
            if (current.getMessage() != null) {
                messages.append(current.getMessage()).append(" | ");
            }
            current = current.getCause();
        }
        return messages.toString();
    }

    private static void deleteRecursively(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            List<Path> ordered = new ArrayList<>(paths.collect(Collectors.toList()));
            Collections.reverse(ordered);
            for (Path path : ordered) {
                Files.deleteIfExists(path);
            }
        } catch (Exception e) {
            log.warn("Failed to delete test checkpoint directory {}", root, e);
        }
    }
}
