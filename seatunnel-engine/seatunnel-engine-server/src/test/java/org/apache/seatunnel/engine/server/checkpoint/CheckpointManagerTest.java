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

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorageFactory;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.savepoint.SavepointMeta;
import org.apache.seatunnel.engine.checkpoint.storage.savepoint.SavepointRequest;
import org.apache.seatunnel.engine.checkpoint.storage.savepoint.SavepointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.savepoint.SavepointWriter;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.FactoryUtil;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.savepoint.serialization.SavepointWireCodec;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.mockito.Mockito;

import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

import static org.apache.seatunnel.engine.common.Constant.IMAP_RUNNING_JOB_STATE;

@DisabledOnOs(OS.WINDOWS)
public class CheckpointManagerTest extends AbstractSeaTunnelServerTest {

    @Test
    public void testFinishedPipelineShouldCleanupCounterAndCheckpointState() throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(checkpointStorage, jobId, 1L);
        CounterStateStore<String> checkpointCounterStore =
                server.getEngineContext().getStateStores().checkpointCounterStore();
        String counterKey = StateStoreCheckpointIDCounter.convertLongIntToBase64(jobId, 1);
        checkpointCounterStore.set(counterKey, 2L);
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, new CheckpointConfig());

        Assertions.assertEquals(
                2L, checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get());
        checkpointManager.listenPipeline(1, PipelineStatus.FINISHED).join();
        Assertions.assertNull(checkpointCounterStore.get(counterKey));
        checkpointManager.clearCheckpointIfNeed(JobStatus.FINISHED);
        Assertions.assertTrue(checkpointStorage.getAllCheckpoints(jobId + "").isEmpty());
    }

    @Test
    public void testStartWithSavepointShouldResumeNextCheckpointIdFromStoredCheckpoint()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        long restoredCheckpointId = 7L;
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(
                checkpointStorage, jobId, restoredCheckpointId, CheckpointType.SAVEPOINT_TYPE);

        CheckpointManager checkpointManager =
                createCheckpointManager(
                        jobId,
                        true,
                        RestoreMode.SAVEPOINT,
                        jobId,
                        checkpointStorage,
                        new CheckpointConfig());

        long nextCheckpointId =
                checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get();

        Assertions.assertEquals(restoredCheckpointId + 1L, nextCheckpointId);
        Assertions.assertEquals(
                restoredCheckpointId + 1L,
                checkpointManager
                        .getCheckpointCoordinator(1)
                        .getCheckpointIdCounter()
                        .getAndIncrement());
        Assertions.assertEquals(
                restoredCheckpointId + 2L,
                checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get());
    }

    @Test
    public void testSavepointRestoreResolvesAndReadsBundleOnceForAllPipelines() throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        long sourceJobId = jobId + 1L;
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        SavepointStorage savepointStorage = (SavepointStorage) checkpointStorage;
        try {
            SavepointRequest request =
                    new SavepointRequest(
                            String.valueOf(sourceJobId),
                            "savepoint-restore-once",
                            "attempt-restore-once",
                            new HashSet<>(Arrays.asList(1, 2, 3, 4)));
            SavepointWriter writer = savepointStorage.beginSavepoint(request);
            for (int pipelineId = 1; pipelineId <= 4; pipelineId++) {
                CompletedCheckpoint completedCheckpoint =
                        new CompletedCheckpoint(
                                sourceJobId,
                                pipelineId,
                                10L,
                                Instant.now().toEpochMilli(),
                                CheckpointType.SAVEPOINT_TYPE,
                                Instant.now().toEpochMilli(),
                                new HashMap<>(),
                                new HashMap<>());
                writer.writePipeline(
                        PipelineState.builder()
                                .jobId(String.valueOf(sourceJobId))
                                .pipelineId(pipelineId)
                                .checkpointId(10L)
                                .states(
                                        SavepointWireCodec.encode(
                                                SavepointWireCodec.fromCompletedCheckpoint(
                                                        completedCheckpoint)))
                                .build());
            }
            writer.commitSavepoint(
                    new SavepointMeta(
                            1,
                            request.getSavepointId(),
                            request.getJobId(),
                            "test",
                            System.currentTimeMillis(),
                            null,
                            null));

            SavepointStorage countingStorage = Mockito.spy(savepointStorage);
            Map<Integer, CheckpointPlan> planMap = new HashMap<>();
            for (int pipelineId = 1; pipelineId <= 4; pipelineId++) {
                planMap.put(pipelineId, CheckpointPlan.builder().pipelineId(pipelineId).build());
            }
            CheckpointManager checkpointManager =
                    new CheckpointManager(
                            jobId,
                            true,
                            RestoreMode.SAVEPOINT,
                            sourceJobId,
                            false,
                            nodeEngine,
                            null,
                            planMap,
                            new CheckpointConfig(),
                            checkpointStorage,
                            countingStorage,
                            instance.getExecutorService("test"),
                            nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE),
                            server.getEngineContext(),
                            null);

            for (int pipelineId = 1; pipelineId <= 4; pipelineId++) {
                Assertions.assertEquals(
                        11L,
                        checkpointManager
                                .getCheckpointCoordinator(pipelineId)
                                .getCheckpointIdCounter()
                                .get(),
                        "every pipeline must resume after the restored checkpoint");
            }
            Mockito.verify(countingStorage, Mockito.times(1))
                    .listCompletedSavepoints(String.valueOf(sourceJobId));
            Mockito.verify(countingStorage, Mockito.times(1))
                    .readSavepoint(Mockito.eq(String.valueOf(sourceJobId)), Mockito.anyString());
        } finally {
            savepointStorage.deleteSavepoints(String.valueOf(sourceJobId));
            checkpointStorage.deleteCheckpoint(String.valueOf(jobId));
        }
    }

    @Test
    public void testStartWithCheckpointShouldResumeNextCheckpointIdFromStoredCheckpoint()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        long restoredCheckpointId = 7L;
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(
                checkpointStorage,
                jobId,
                restoredCheckpointId,
                CheckpointType.COMPLETED_POINT_TYPE);

        CheckpointManager checkpointManager =
                createCheckpointManager(
                        jobId,
                        true,
                        RestoreMode.CHECKPOINT,
                        jobId,
                        checkpointStorage,
                        new CheckpointConfig());

        long nextCheckpointId =
                checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get();

        Assertions.assertEquals(restoredCheckpointId + 1L, nextCheckpointId);
        Assertions.assertEquals(
                restoredCheckpointId + 1L,
                checkpointManager
                        .getCheckpointCoordinator(1)
                        .getCheckpointIdCounter()
                        .getAndIncrement());
        Assertions.assertEquals(
                restoredCheckpointId + 2L,
                checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get());
    }

    @Test
    public void testMasterFailoverRestoreShouldLoadLatestCheckpointOfOwnJob() throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(checkpointStorage, jobId, 7L);

        // A normally submitted job has no restore source; after a master switch it is
        // re-initialized with restart = true and must still continue from its own checkpoint.
        CheckpointManager checkpointManager =
                createCheckpointManager(
                        jobId,
                        true,
                        RestoreMode.NONE,
                        null,
                        true,
                        checkpointStorage,
                        new CheckpointConfig());

        Assertions.assertEquals(
                8L, checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get());
    }

    @Test
    public void testMasterFailoverRestoreShouldPreferOwnLatestCheckpointOverSavepoint()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(checkpointStorage, jobId, 3L, CheckpointType.SAVEPOINT_TYPE);
        // checkpoint files are ordered by their store timestamp (millis)
        Thread.sleep(5);
        storeCompletedCheckpoint(checkpointStorage, jobId, 7L);

        // Job started with -r and later hit a master switch: resume from checkpoint 7, not
        // from the savepoint it was originally restored from.
        CheckpointManager checkpointManager =
                createCheckpointManager(
                        jobId,
                        true,
                        RestoreMode.SAVEPOINT,
                        jobId,
                        true,
                        checkpointStorage,
                        new CheckpointConfig());

        Assertions.assertEquals(
                8L, checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get());
    }

    @Test
    public void testMasterFailoverRestoreShouldFallBackToSourceJobWithoutOwnCheckpoint()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        long sourceJobId = jobId + 1;
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(checkpointStorage, sourceJobId, 5L);

        CheckpointManager checkpointManager =
                createCheckpointManager(
                        jobId,
                        true,
                        RestoreMode.CHECKPOINT,
                        sourceJobId,
                        true,
                        checkpointStorage,
                        new CheckpointConfig());

        Assertions.assertEquals(
                6L, checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get());
    }

    private CheckpointStorage createCheckpointStorage() throws CheckpointStorageException {
        return FactoryUtil.discoverFactory(
                        Thread.currentThread().getContextClassLoader(),
                        CheckpointStorageFactory.class,
                        new CheckpointStorageConfig().getStorage())
                .create(new HashMap<>());
    }

    private void storeCompletedCheckpoint(
            CheckpointStorage checkpointStorage, long jobId, long checkpointId)
            throws CheckpointStorageException {
        storeCompletedCheckpoint(
                checkpointStorage, jobId, checkpointId, CheckpointType.COMPLETED_POINT_TYPE);
    }

    private void storeCompletedCheckpoint(
            CheckpointStorage checkpointStorage,
            long jobId,
            long checkpointId,
            CheckpointType checkpointType)
            throws CheckpointStorageException {
        CompletedCheckpoint completedCheckpoint =
                new CompletedCheckpoint(
                        jobId,
                        1,
                        checkpointId,
                        Instant.now().toEpochMilli(),
                        checkpointType,
                        Instant.now().toEpochMilli(),
                        new HashMap<>(),
                        new HashMap<>());
        checkpointStorage.storeCheckPoint(
                PipelineState.builder()
                        .jobId(jobId + "")
                        .pipelineId(1)
                        .checkpointId(checkpointId)
                        .states(new ProtoStuffSerializer().serialize(completedCheckpoint))
                        .build());
    }

    @Test
    public void testMasterFailoverWithCurrentCheckpointsSkipsOriginalBundleLookup()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        long sourceJobId = jobId + 1L;
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(checkpointStorage, jobId, 3L);
        SavepointStorage originalStorage = Mockito.mock(SavepointStorage.class);
        Mockito.when(originalStorage.listCompletedSavepoints(Mockito.anyString()))
                .thenThrow(new RuntimeException("historical savepoint storage is unavailable"));

        Map<Integer, CheckpointPlan> planMap = new HashMap<>();
        planMap.put(1, CheckpointPlan.builder().pipelineId(1).build());
        CheckpointManager checkpointManager =
                new CheckpointManager(
                        jobId,
                        true,
                        RestoreMode.SAVEPOINT,
                        sourceJobId,
                        true,
                        nodeEngine,
                        null,
                        planMap,
                        new CheckpointConfig(),
                        checkpointStorage,
                        originalStorage,
                        instance.getExecutorService("test"),
                        nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE),
                        server.getEngineContext(),
                        null);

        Assertions.assertEquals(
                4L,
                checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get(),
                "the takeover must resume from the current job checkpoint");
        Mockito.verify(originalStorage, Mockito.never())
                .listCompletedSavepoints(Mockito.anyString());
    }

    @Test
    public void testMasterFailoverResolvesOriginalBundleOnceWhenAPipelineNeedsIt()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        long sourceJobId = jobId + 1L;
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        SavepointStorage savepointStorage = (SavepointStorage) checkpointStorage;
        storeCompletedCheckpoint(checkpointStorage, jobId, 5L);
        writeTwoPipelineBundle(savepointStorage, sourceJobId, 10L);

        SavepointStorage countingStorage = Mockito.spy(savepointStorage);
        Map<Integer, CheckpointPlan> planMap = new HashMap<>();
        planMap.put(1, CheckpointPlan.builder().pipelineId(1).build());
        planMap.put(2, CheckpointPlan.builder().pipelineId(2).build());
        CheckpointManager checkpointManager =
                new CheckpointManager(
                        jobId,
                        true,
                        RestoreMode.SAVEPOINT,
                        sourceJobId,
                        true,
                        nodeEngine,
                        null,
                        planMap,
                        new CheckpointConfig(),
                        checkpointStorage,
                        countingStorage,
                        instance.getExecutorService("test"),
                        nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE),
                        server.getEngineContext(),
                        null);

        Assertions.assertEquals(
                6L, checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get());
        Assertions.assertEquals(
                11L, checkpointManager.getCheckpointCoordinator(2).getCheckpointIdCounter().get());
        Mockito.verify(countingStorage, Mockito.times(1))
                .listCompletedSavepoints(String.valueOf(sourceJobId));
        Mockito.verify(countingStorage, Mockito.times(1))
                .readSavepoint(Mockito.eq(String.valueOf(sourceJobId)), Mockito.anyString());
    }

    @Test
    public void testManualSavepointRestoreWorksWithPeriodicCheckpointsDisabled() throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        long sourceJobId = jobId + 1L;
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        SavepointStorage savepointStorage = (SavepointStorage) checkpointStorage;
        writeTwoPipelineBundle(savepointStorage, sourceJobId, 7L);

        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setCheckpointEnable(false);
        Map<Integer, CheckpointPlan> planMap = new HashMap<>();
        planMap.put(1, CheckpointPlan.builder().pipelineId(1).build());
        CheckpointManager checkpointManager =
                new CheckpointManager(
                        jobId,
                        true,
                        RestoreMode.SAVEPOINT,
                        sourceJobId,
                        false,
                        nodeEngine,
                        null,
                        planMap,
                        checkpointConfig,
                        checkpointStorage,
                        savepointStorage,
                        instance.getExecutorService("test"),
                        nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE),
                        server.getEngineContext(),
                        null);

        Assertions.assertEquals(
                8L,
                checkpointManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get(),
                "an explicit savepoint restore must not depend on the periodic checkpoint timer");
    }

    private void writeTwoPipelineBundle(
            SavepointStorage savepointStorage, long jobId, long checkpointId) throws Exception {
        SavepointRequest request =
                new SavepointRequest(
                        String.valueOf(jobId),
                        "savepoint-takeover-" + jobId,
                        "attempt-takeover-" + jobId,
                        new HashSet<>(Arrays.asList(1, 2)));
        SavepointWriter writer = savepointStorage.beginSavepoint(request);
        long now = Instant.now().toEpochMilli();
        for (int pipelineId = 1; pipelineId <= 2; pipelineId++) {
            CompletedCheckpoint completedCheckpoint =
                    new CompletedCheckpoint(
                            jobId,
                            pipelineId,
                            checkpointId,
                            now,
                            CheckpointType.SAVEPOINT_TYPE,
                            now,
                            new HashMap<>(),
                            new HashMap<>());
            writer.writePipeline(
                    PipelineState.builder()
                            .jobId(String.valueOf(jobId))
                            .pipelineId(pipelineId)
                            .checkpointId(checkpointId)
                            .states(
                                    SavepointWireCodec.encode(
                                            SavepointWireCodec.fromCompletedCheckpoint(
                                                    completedCheckpoint)))
                            .build());
        }
        writer.commitSavepoint(
                new SavepointMeta(
                        1,
                        request.getSavepointId(),
                        request.getJobId(),
                        "test",
                        System.currentTimeMillis(),
                        null,
                        null));
    }

    private CheckpointManager createCheckpointManager(
            long jobId,
            boolean isStartWithSavePoint,
            CheckpointStorage checkpointStorage,
            CheckpointConfig checkpointConfig) {
        return createCheckpointManager(
                jobId,
                isStartWithSavePoint,
                isStartWithSavePoint ? RestoreMode.SAVEPOINT : RestoreMode.NONE,
                isStartWithSavePoint ? jobId : null,
                checkpointStorage,
                checkpointConfig);
    }

    private CheckpointManager createCheckpointManager(
            long jobId,
            boolean isRestoreJob,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            CheckpointStorage checkpointStorage,
            CheckpointConfig checkpointConfig) {
        return createCheckpointManager(
                jobId,
                isRestoreJob,
                restoreMode,
                restoreSourceJobId,
                false,
                checkpointStorage,
                checkpointConfig);
    }

    private CheckpointManager createCheckpointManager(
            long jobId,
            boolean isRestoreJob,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            boolean masterFailoverRestore,
            CheckpointStorage checkpointStorage,
            CheckpointConfig checkpointConfig) {
        Map<Integer, CheckpointPlan> planMap = new HashMap<>();
        planMap.put(1, CheckpointPlan.builder().pipelineId(1).build());
        return new CheckpointManager(
                jobId,
                isRestoreJob,
                restoreMode,
                restoreSourceJobId,
                masterFailoverRestore,
                nodeEngine,
                null,
                planMap,
                checkpointConfig,
                checkpointStorage,
                null,
                instance.getExecutorService("test"),
                nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE),
                server.getEngineContext(),
                null);
    }

    @Test
    public void testRetainCheckpointAfterCancelledWhenEnabled() throws CheckpointStorageException {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(checkpointStorage, jobId, 1L);

        CheckpointConfig config = new CheckpointConfig();
        config.setRetainAfterJobCancelled(true);
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, config);

        // Checkpoint should be retained on CANCELED when retainAfterJobCancelled=true
        checkpointManager.clearCheckpointIfNeed(JobStatus.CANCELED);
        Assertions.assertFalse(
                checkpointStorage.getAllCheckpoints(jobId + "").isEmpty(),
                "Checkpoint should be retained after cancel when retain-after-job-cancelled is enabled");
    }

    @Test
    public void testDeleteCheckpointAfterFinishedEvenWhenRetainEnabled()
            throws CheckpointStorageException {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(checkpointStorage, jobId, 1L);

        CheckpointConfig config = new CheckpointConfig();
        config.setRetainAfterJobCancelled(true);
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, config);

        // Checkpoint should still be deleted on FINISHED even when retainAfterJobCancelled=true
        checkpointManager.clearCheckpointIfNeed(JobStatus.FINISHED);
        Assertions.assertTrue(
                checkpointStorage.getAllCheckpoints(jobId + "").isEmpty(),
                "Checkpoint should be cleaned up after FINISHED regardless of retain setting");
    }

    @Test
    public void testDeleteCheckpointAfterCancelledWhenRetainDisabled()
            throws CheckpointStorageException {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(checkpointStorage, jobId, 1L);

        CheckpointConfig config = new CheckpointConfig();
        // retainAfterJobCancelled defaults to false
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, config);

        // Default behavior: checkpoint should be deleted on CANCELED
        checkpointManager.clearCheckpointIfNeed(JobStatus.CANCELED);
        Assertions.assertTrue(
                checkpointStorage.getAllCheckpoints(jobId + "").isEmpty(),
                "Checkpoint should be cleaned up after cancel when retain is disabled (default)");
    }
}
