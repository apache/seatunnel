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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorageFactory;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorage;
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
import org.apache.seatunnel.engine.server.task.record.Barrier;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.mockito.Mockito;

import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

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
        storeCompletedCheckpoint(checkpointStorage, jobId, 1, checkpointId, checkpointType);
    }

    private void storeCompletedCheckpoint(
            CheckpointStorage checkpointStorage,
            long jobId,
            int pipelineId,
            long checkpointId,
            CheckpointType checkpointType)
            throws CheckpointStorageException {
        CompletedCheckpoint completedCheckpoint =
                new CompletedCheckpoint(
                        jobId,
                        pipelineId,
                        checkpointId,
                        Instant.now().toEpochMilli(),
                        checkpointType,
                        Instant.now().toEpochMilli(),
                        new HashMap<>(),
                        new HashMap<>());
        checkpointStorage.storeCheckPoint(
                PipelineState.builder()
                        .jobId(jobId + "")
                        .pipelineId(pipelineId)
                        .checkpointId(checkpointId)
                        .states(new ProtoStuffSerializer().serialize(completedCheckpoint))
                        .build());
    }

    /**
     * A fresh job whose pipeline finished cleanly before any savepoint persists its completion
     * marker at finalization. After a master switch the rebuilt manager classifies that marker and
     * keeps the finished pipeline out of the first savepoint fan-out, instead of rejecting it and
     * force-stopping the still-healthy sibling.
     */
    @Test
    public void testMasterFailoverRebuildSkipsNaturallyFinishedPipelineOfFreshJob()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, new CheckpointConfig(), 2);
        // Pipeline 1 finished cleanly on its own; no savepoint was ever requested. The
        // finalization persists the completed-point checkpoint under the job's own namespace.
        checkpointManager
                .getCheckpointCoordinator(1)
                .completePendingCheckpoint(
                        completedCheckpoint(
                                jobId,
                                1,
                                Barrier.PREPARE_CLOSE_BARRIER_ID,
                                CheckpointType.COMPLETED_POINT_TYPE));
        // Pipeline 2 kept running and has an ordinary checkpoint to continue from.
        storeCompletedCheckpoint(checkpointStorage, jobId, 2, 6L, CheckpointType.CHECKPOINT_TYPE);

        CheckpointManager rebuiltManager =
                createCheckpointManager(
                        jobId,
                        true,
                        RestoreMode.NONE,
                        null,
                        true,
                        checkpointStorage,
                        new CheckpointConfig(),
                        2);

        Assertions.assertTrue(
                rebuiltManager.isCompletedBeforeRestore(1),
                "the natural completion marker found on the new master must keep the finished"
                        + " pipeline out of the first savepoint");
        Assertions.assertFalse(
                rebuiltManager.isCompletedBeforeRestore(2),
                "a pipeline with running state must be restored and run again");
        Assertions.assertEquals(
                new HashSet<>(Collections.singletonList(2)),
                rebuiltManager.selectSavepointCoordinators().keySet(),
                "the first savepoint of the rebuilt job must skip the naturally finished"
                        + " pipeline instead of rejecting it");
        Assertions.assertEquals(
                7L,
                rebuiltManager.getCheckpointCoordinator(2).getCheckpointIdCounter().get(),
                "the restored pipeline must continue after its stored checkpoint");
        Assertions.assertEquals(
                1L,
                rebuiltManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get(),
                "a completion marker is not a counter position and must stay at the initial"
                        + " value");
    }

    /**
     * A BATCH job without 'checkpoint.interval' disables periodic checkpointing, but natural
     * finalization still persists the completion marker. A master switch must therefore read the
     * job's own latest state for the skip decision even though periodic checkpoints are off.
     */
    @Test
    public void testMasterFailoverRebuildSkipsNaturallyFinishedPipelineWithoutPeriodicCheckpoints()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setCheckpointEnable(false);
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, checkpointConfig, 2);
        checkpointManager
                .getCheckpointCoordinator(1)
                .completePendingCheckpoint(
                        completedCheckpoint(
                                jobId,
                                1,
                                Barrier.PREPARE_CLOSE_BARRIER_ID,
                                CheckpointType.COMPLETED_POINT_TYPE));

        CheckpointManager rebuiltManager =
                createCheckpointManager(
                        jobId,
                        true,
                        RestoreMode.NONE,
                        null,
                        true,
                        checkpointStorage,
                        checkpointConfig,
                        2);

        Assertions.assertTrue(
                rebuiltManager.isCompletedBeforeRestore(1),
                "the completion marker of a naturally finished pipeline must still be loaded"
                        + " after a master switch when periodic checkpoints are disabled");
        Assertions.assertEquals(
                new HashSet<>(Collections.singletonList(2)),
                rebuiltManager.selectSavepointCoordinators().keySet(),
                "the first savepoint after a master switch must skip the finished pipeline");
    }

    /**
     * A savepoint requested while a sibling pipeline is inside its completion-notification window
     * must wait for the settled outcome instead of rejecting the pipeline: the pipeline is about to
     * end {@code FINISHED}, and rejecting it would fail the request and force-stop the healthy
     * sibling.
     */
    @Test
    public void testSavepointFanOutWaitsForFinishingPipelineToSettleCleanly() throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, new CheckpointConfig(), 2);
        CheckpointCoordinator finishing =
                Mockito.spy(checkpointManager.getCheckpointCoordinator(1));
        CountDownLatch notificationStarted = new CountDownLatch(1);
        CountDownLatch releaseNotification = new CountDownLatch(1);
        Mockito.doAnswer(
                        invocation -> {
                            notificationStarted.countDown();
                            releaseNotification.await(30, TimeUnit.SECONDS);
                            return new InvocationFuture<?>[0];
                        })
                .when(finishing)
                .notifyCheckpointCompleted(Mockito.any());
        replaceCoordinator(checkpointManager, 1, finishing);

        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            Future<?> finalization =
                    executorService.submit(
                            () ->
                                    finishing.completePendingCheckpoint(
                                            completedCheckpoint(
                                                    jobId,
                                                    1,
                                                    Barrier.PREPARE_CLOSE_BARRIER_ID,
                                                    CheckpointType.COMPLETED_POINT_TYPE)));
            Assertions.assertTrue(
                    notificationStarted.await(30, TimeUnit.SECONDS),
                    "the final checkpoint must reach its completion notification");
            Assertions.assertTrue(
                    finishing.isCompleted(),
                    "the final checkpoint is published before its notification");
            Assertions.assertFalse(
                    finishing.isCleanlyCompleted(),
                    "a pipeline inside its completion-notification window is not skippable yet");

            Future<Map<Integer, CheckpointCoordinator>> selection =
                    executorService.submit(checkpointManager::selectSavepointCoordinators);
            Assertions.assertThrows(
                    TimeoutException.class,
                    () -> selection.get(500, TimeUnit.MILLISECONDS),
                    "the fan-out selection must wait for the in-flight finalization instead of"
                            + " rejecting the pipeline that is about to finish cleanly");

            releaseNotification.countDown();
            finalization.get(30, TimeUnit.SECONDS);
            Map<Integer, CheckpointCoordinator> selected = selection.get(30, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    new HashSet<>(Collections.singletonList(2)),
                    selected.keySet(),
                    "the pipeline that finished cleanly while the request waited is skipped, so"
                            + " the savepoint can succeed");
            Assertions.assertTrue(
                    finishing.isCleanlyCompleted(),
                    "the finalization settled as a clean completion");
        } finally {
            executorService.shutdownNow();
        }
    }

    /**
     * A savepoint requested while a sibling pipeline is inside its completion-notification window
     * must fail before any sibling barrier is issued when the finalization ends {@code FAILED}: the
     * request reports the original failure and the job stays retryable instead of being
     * force-stopped after a sibling already suspended.
     */
    @Test
    public void testSavepointFanOutFailsBeforeAnyBarrierWhenFinishingPipelineFails()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, new CheckpointConfig(), 2);
        CheckpointCoordinator finishing =
                Mockito.spy(checkpointManager.getCheckpointCoordinator(1));
        CountDownLatch notificationStarted = new CountDownLatch(1);
        CountDownLatch releaseNotification = new CountDownLatch(1);
        Mockito.doAnswer(
                        invocation -> {
                            notificationStarted.countDown();
                            releaseNotification.await(30, TimeUnit.SECONDS);
                            throw new IllegalStateException("worker lost");
                        })
                .when(finishing)
                .notifyCheckpointCompleted(Mockito.any());
        replaceCoordinator(checkpointManager, 1, finishing);

        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            Future<?> finalization =
                    executorService.submit(
                            () ->
                                    finishing.completePendingCheckpoint(
                                            completedCheckpoint(
                                                    jobId,
                                                    1,
                                                    Barrier.PREPARE_CLOSE_BARRIER_ID,
                                                    CheckpointType.COMPLETED_POINT_TYPE)));
            Assertions.assertTrue(
                    notificationStarted.await(30, TimeUnit.SECONDS),
                    "the final checkpoint must reach its completion notification");

            Future<Map<Integer, CheckpointCoordinator>> selection =
                    executorService.submit(checkpointManager::selectSavepointCoordinators);
            Assertions.assertThrows(
                    TimeoutException.class,
                    () -> selection.get(500, TimeUnit.MILLISECONDS),
                    "the fan-out selection must wait for the in-flight finalization before it"
                            + " decides");

            releaseNotification.countDown();
            try {
                finalization.get(30, TimeUnit.SECONDS);
            } catch (ExecutionException tolerated) {
                // The injected notification failure fails the coordinator; the unit-test manager
                // has no job master, so the error path can also surface through this future.
            }
            ExecutionException selectionFailure =
                    Assertions.assertThrows(
                            ExecutionException.class,
                            () -> selection.get(30, TimeUnit.SECONDS),
                            "the savepoint fan-out must fail when the finishing pipeline ends"
                                    + " FAILED");
            Assertions.assertTrue(
                    selectionFailure.getCause() instanceof CheckpointException,
                    "the fan-out failure must carry the checkpoint failure of the finishing"
                            + " pipeline: "
                            + selectionFailure.getCause());
            Assertions.assertEquals(
                    CheckpointCloseReason.CHECKPOINT_NOTIFY_COMPLETE_FAILED,
                    ((CheckpointException) selectionFailure.getCause())
                            .getCheckpointFailureReason(),
                    "the request must fail with the finalization failure before any sibling"
                            + " barrier is irreversible");
            Assertions.assertFalse(
                    finishing.isCleanlyCompleted(),
                    "a pipeline whose final notification failed is not cleanly completed");
        } finally {
            executorService.shutdownNow();
        }
    }

    /**
     * A savepoint requested while a sibling's natural-completion checkpoint is still waiting for
     * task acknowledgements must wait for it instead of letting it turn into a coordinator shutdown
     * rejection after a healthy sibling has already suspended.
     */
    @Test
    public void testSavepointFanOutWaitsForPendingFinalCheckpointToSettleCleanly()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, new CheckpointConfig(), 2);
        CheckpointCoordinator finishing =
                Mockito.spy(checkpointManager.getCheckpointCoordinator(1));
        Mockito.doReturn(true).when(finishing).hasPendingCompletedCheckpoint();
        replaceCoordinator(checkpointManager, 1, finishing);
        Assertions.assertFalse(
                finishing.isCompleted(), "the final checkpoint is not published while tasks ack");
        Assertions.assertTrue(
                finishing.hasPendingCompletedCheckpoint(),
                "the in-flight completion checkpoint must be visible before publication");

        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            Future<Map<Integer, CheckpointCoordinator>> selection =
                    executorService.submit(checkpointManager::selectSavepointCoordinators);
            Assertions.assertThrows(
                    TimeoutException.class,
                    () -> selection.get(500, TimeUnit.MILLISECONDS),
                    "the fan-out selection must wait for the in-flight final checkpoint");

            finishing.completePendingCheckpoint(
                    completedCheckpoint(
                            jobId,
                            1,
                            Barrier.PREPARE_CLOSE_BARRIER_ID,
                            CheckpointType.COMPLETED_POINT_TYPE));

            Map<Integer, CheckpointCoordinator> selected = selection.get(30, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    new HashSet<>(Collections.singletonList(2)),
                    selected.keySet(),
                    "the pipeline that settled its final checkpoint cleanly is skipped");
            Assertions.assertTrue(
                    finishing.isCleanlyCompleted(),
                    "the pending final checkpoint must settle as a clean completion");
        } finally {
            executorService.shutdownNow();
        }
    }

    /**
     * A savepoint requested while a sibling's natural-completion checkpoint is still being
     * acknowledged must fail before any sibling barrier is issued when that checkpoint fails.
     */
    @Test
    public void testSavepointFanOutFailsBeforeAnyBarrierWhenPendingFinalCheckpointFails()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, new CheckpointConfig(), 2);
        CheckpointCoordinator finishing =
                Mockito.spy(checkpointManager.getCheckpointCoordinator(1));
        Mockito.doReturn(true).when(finishing).hasPendingCompletedCheckpoint();
        Mockito.doThrow(new IllegalStateException("worker lost"))
                .when(finishing)
                .notifyCheckpointCompleted(Mockito.any());
        replaceCoordinator(checkpointManager, 1, finishing);

        Assertions.assertFalse(
                finishing.isCompleted(), "the final checkpoint is not published while tasks ack");
        Assertions.assertTrue(
                finishing.hasPendingCompletedCheckpoint(),
                "the in-flight completion checkpoint must be visible before publication");

        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            Future<Map<Integer, CheckpointCoordinator>> selection =
                    executorService.submit(checkpointManager::selectSavepointCoordinators);
            Assertions.assertThrows(
                    TimeoutException.class,
                    () -> selection.get(500, TimeUnit.MILLISECONDS),
                    "the fan-out selection must wait for the in-flight final checkpoint");

            executorService.submit(
                    () ->
                            finishing.completePendingCheckpoint(
                                    completedCheckpoint(
                                            jobId,
                                            1,
                                            Barrier.PREPARE_CLOSE_BARRIER_ID,
                                            CheckpointType.COMPLETED_POINT_TYPE)));

            ExecutionException selectionFailure =
                    Assertions.assertThrows(
                            ExecutionException.class,
                            () -> selection.get(30, TimeUnit.SECONDS),
                            "the savepoint fan-out must fail when the in-flight final checkpoint"
                                    + " ends FAILED");
            Assertions.assertTrue(
                    selectionFailure.getCause() instanceof CheckpointException,
                    "the fan-out failure must carry the checkpoint failure of the finishing"
                            + " pipeline: "
                            + selectionFailure.getCause());
            Assertions.assertEquals(
                    CheckpointCloseReason.CHECKPOINT_NOTIFY_COMPLETE_FAILED,
                    ((CheckpointException) selectionFailure.getCause())
                            .getCheckpointFailureReason(),
                    "the request must fail with the finalization failure before any sibling"
                            + " barrier is irreversible");
            Assertions.assertFalse(
                    finishing.isCleanlyCompleted(),
                    "a pipeline whose final checkpoint failed is not cleanly completed");
        } finally {
            executorService.shutdownNow();
        }
    }

    @SuppressWarnings("unchecked")
    private void replaceCoordinator(
            CheckpointManager checkpointManager,
            int pipelineId,
            CheckpointCoordinator replacement) {
        Map<Integer, CheckpointCoordinator> coordinatorMap =
                (Map<Integer, CheckpointCoordinator>)
                        ReflectionUtils.getField(checkpointManager, "coordinatorMap")
                                .orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "coordinatorMap field not found"));
        coordinatorMap.put(pipelineId, replacement);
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
            boolean isStartWithSavePoint,
            CheckpointStorage checkpointStorage,
            CheckpointConfig checkpointConfig,
            int pipelineCount) {
        return createCheckpointManager(
                jobId,
                isStartWithSavePoint,
                isStartWithSavePoint ? RestoreMode.SAVEPOINT : RestoreMode.NONE,
                isStartWithSavePoint ? jobId : null,
                false,
                checkpointStorage,
                checkpointConfig,
                pipelineCount);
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
        return createCheckpointManager(
                jobId,
                isRestoreJob,
                restoreMode,
                restoreSourceJobId,
                masterFailoverRestore,
                checkpointStorage,
                checkpointConfig,
                1);
    }

    private CheckpointManager createCheckpointManager(
            long jobId,
            boolean isRestoreJob,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            boolean masterFailoverRestore,
            CheckpointStorage checkpointStorage,
            CheckpointConfig checkpointConfig,
            int pipelineCount) {
        Map<Integer, CheckpointPlan> planMap = new HashMap<>();
        for (int pipelineId = 1; pipelineId <= pipelineCount; pipelineId++) {
            planMap.put(pipelineId, CheckpointPlan.builder().pipelineId(pipelineId).build());
        }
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

    /**
     * The savepoint fan-out may only skip a pipeline that ended <em>without error</em>. The
     * selection is exercised on real coordinators: one that completed its final checkpoint, one
     * that was cancelled and one that is still running. A failed or cancelled pipeline also ended,
     * but it must still take part so the request is reported as failed instead of silently
     * succeeding, and only the cleanly completed pipeline is recorded durably as skipped.
     */
    @Test
    public void testSavepointFanOutSkipsOnlyCleanlyCompletedPipelines() throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, new CheckpointConfig(), 3);
        checkpointManager
                .getCheckpointCoordinator(1)
                .completePendingCheckpoint(
                        completedCheckpoint(jobId, 1, 3L, CheckpointType.COMPLETED_POINT_TYPE));
        checkpointManager.getCheckpointCoordinator(2).cancelCheckpoint().join();

        Map<Integer, CheckpointCoordinator> selected =
                checkpointManager.selectSavepointCoordinators();

        Assertions.assertEquals(
                new HashSet<>(Arrays.asList(2, 3)),
                selected.keySet(),
                "Only a cleanly completed pipeline may be skipped; a cancelled or running pipeline "
                        + "must still make the savepoint fail");
        Assertions.assertTrue(
                checkpointManager.getCheckpointCoordinator(1).isCleanlyCompleted(),
                "a pipeline that finished its final checkpoint cleanly is completed");
        Assertions.assertFalse(
                checkpointManager.getCheckpointCoordinator(2).isCleanlyCompleted(),
                "a cancelled pipeline is not cleanly completed");
        Assertions.assertFalse(
                checkpointManager.getCheckpointCoordinator(3).isCleanlyCompleted(),
                "a running pipeline is not cleanly completed");

        CompletedCheckpoint marker = readLatestCheckpoint(checkpointStorage, jobId, 1);
        Assertions.assertNotNull(
                marker, "the skipped pipeline must be recorded durably with its final checkpoint");
        Assertions.assertEquals(
                CheckpointType.COMPLETED_POINT_TYPE,
                marker.getCheckpointType(),
                "the durable completion marker is the pipeline's completed-point checkpoint");
        Assertions.assertNull(
                readLatestCheckpoint(checkpointStorage, jobId, 2),
                "a cancelled pipeline has no completion marker");
        Assertions.assertNull(
                readLatestCheckpoint(checkpointStorage, jobId, 3),
                "a running pipeline has no completion marker");

        long allCompletedJobId = jobId + 1;
        CheckpointManager allCompletedManager =
                createCheckpointManager(
                        allCompletedJobId, false, checkpointStorage, new CheckpointConfig(), 1);
        allCompletedManager
                .getCheckpointCoordinator(1)
                .completePendingCheckpoint(
                        completedCheckpoint(
                                allCompletedJobId, 1, 3L, CheckpointType.COMPLETED_POINT_TYPE));
        Assertions.assertTrue(
                allCompletedManager.selectSavepointCoordinators().isEmpty(),
                "A request where every pipeline already completed cleanly has no participant");
    }

    /**
     * The completion marker of a finished sibling is written before any active coordinator starts a
     * barrier. A storage failure in that preparation step must fail the request without leaving a
     * skip set behind, because {@code isSavePointEnd()} would then report a completed savepoint for
     * a job that keeps running. A later retry of the same request has to succeed.
     */
    @Test
    public void testSavepointMarkerStoreFailureLeavesNoSkipSetAndStaysRetryable() throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = Mockito.spy(createCheckpointStorage());
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, new CheckpointConfig(), 2);
        // Pipeline 1 finished cleanly before the savepoint, pipeline 2 is still running.
        checkpointManager
                .getCheckpointCoordinator(1)
                .completePendingCheckpoint(
                        completedCheckpoint(jobId, 1, 3L, CheckpointType.COMPLETED_POINT_TYPE));

        Mockito.doThrow(new CheckpointStorageException("injected marker store failure"))
                .when(checkpointStorage)
                .storeCheckPoint(Mockito.any());

        Assertions.assertThrows(
                Exception.class, () -> checkpointManager.selectSavepointCoordinators());

        @SuppressWarnings("unchecked")
        Set<Integer> skipSet =
                (Set<Integer>)
                        ReflectionUtils.getField(
                                        checkpointManager, "completedPipelineIdsBeforeSavepoint")
                                .orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "completedPipelineIdsBeforeSavepoint field"
                                                                + " not found"));
        Assertions.assertTrue(
                skipSet.isEmpty(),
                "a rejected request must not leave a skip set behind for a savepoint that never"
                        + " happened");

        // The storage recovers: the retry of the same request selects the running pipeline and
        // persists the marker of the finished one.
        Mockito.doCallRealMethod().when(checkpointStorage).storeCheckPoint(Mockito.any());
        Map<Integer, CheckpointCoordinator> selected =
                checkpointManager.selectSavepointCoordinators();
        Assertions.assertEquals(
                Collections.singleton(2),
                selected.keySet(),
                "the retry must select only the pipeline that is still running");
        Assertions.assertNotNull(
                readLatestCheckpoint(checkpointStorage, jobId, 1),
                "the retry must persist the completion marker of the skipped pipeline");
    }

    /**
     * The completion marker a savepoint accepts for a skipped pipeline is what explains the missing
     * savepoint state of that pipeline on restore: the natural finalization persists the final
     * completed-point checkpoint as the durable completion proof, the savepoint fan-out re-writes
     * the same marker idempotently, and the restore then classifies the pipeline as finished
     * instead of running it again.
     */
    @Test
    public void testSavepointRestoreSkipsPipelineThatCompletedBeforeTheSavepoint()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, new CheckpointConfig(), 2);
        // Pipeline 1 finished cleanly before the savepoint: finalization persists its
        // completed-point checkpoint under the job's own namespace as the completion proof.
        checkpointManager
                .getCheckpointCoordinator(1)
                .completePendingCheckpoint(
                        completedCheckpoint(jobId, 1, 4L, CheckpointType.COMPLETED_POINT_TYPE));
        Assertions.assertEquals(
                CheckpointType.COMPLETED_POINT_TYPE,
                readLatestCheckpoint(checkpointStorage, jobId, 1).getCheckpointType(),
                "the natural finalization persists the completed-point checkpoint durably");

        // The savepoint skips pipeline 1 and records that durably; pipeline 2 stays active.
        Assertions.assertEquals(
                new HashSet<>(Collections.singletonList(2)),
                checkpointManager.selectSavepointCoordinators().keySet(),
                "only the finished pipeline is skipped by the savepoint");
        Assertions.assertEquals(
                CheckpointType.COMPLETED_POINT_TYPE,
                readLatestCheckpoint(checkpointStorage, jobId, 1).getCheckpointType(),
                "the savepoint fan-out re-writes the same completion marker of the skipped"
                        + " pipeline idempotently");

        // Pipeline 2 completes the savepoint itself, which stores its savepoint state.
        checkpointManager
                .getCheckpointCoordinator(2)
                .completePendingCheckpoint(
                        completedCheckpoint(jobId, 2, 9L, CheckpointType.SAVEPOINT_TYPE));

        CheckpointManager restoreManager =
                createCheckpointManager(
                        jobId,
                        true,
                        RestoreMode.SAVEPOINT,
                        jobId,
                        false,
                        checkpointStorage,
                        new CheckpointConfig(),
                        2);

        Assertions.assertTrue(
                restoreManager.isCompletedBeforeRestore(1),
                "a pipeline that finished cleanly before the savepoint must stay finished on restore");
        Assertions.assertFalse(
                restoreManager.isCompletedBeforeRestore(2),
                "a pipeline with savepoint state must be restored and run again");
        Assertions.assertEquals(
                10L,
                restoreManager.getCheckpointCoordinator(2).getCheckpointIdCounter().get(),
                "the restored pipeline must continue after its stored savepoint");
    }

    /**
     * A savepoint request where every pipeline already completed cleanly has no participant and is
     * reported as a failure. It must not leave behind a skip set or durable markers: those would
     * describe a savepoint that never happened and make {@code isSavePointEnd()} report a completed
     * savepoint, which keeps the job's checkpoint data alive through terminal cleanup.
     */
    @Test
    public void testRejectedAllCompletedSavepointDoesNotSuppressTerminalCleanup() throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        // The storage resolves "latest" by the timestamp in the file name. Use a deterministic
        // increasing clock so the regular checkpoint below is strictly newer than the completion
        // marker without depending on wall-clock resolution.
        AtomicLong fileTimestamp = new AtomicLong(System.currentTimeMillis());
        CheckpointStorage checkpointStorage =
                new LocalFileStorage(new HashMap<>()) {
                    @Override
                    public String getCheckPointName(PipelineState state) {
                        return fileTimestamp.getAndIncrement()
                                + "-0-"
                                + state.getPipelineId()
                                + "-"
                                + state.getCheckpointId()
                                + ".ser";
                    }
                };
        CheckpointManager checkpointManager =
                createCheckpointManager(jobId, false, checkpointStorage, new CheckpointConfig(), 1);
        checkpointManager
                .getCheckpointCoordinator(1)
                .completePendingCheckpoint(
                        completedCheckpoint(jobId, 1, 3L, CheckpointType.COMPLETED_POINT_TYPE));
        // A regular checkpoint the job owns; terminal cleanup has to remove it.
        storeCompletedCheckpoint(checkpointStorage, jobId, 1, 2L, CheckpointType.CHECKPOINT_TYPE);

        Assertions.assertTrue(
                checkpointManager.selectSavepointCoordinators().isEmpty(),
                "A request where every pipeline already completed cleanly has no participant");
        Assertions.assertFalse(
                checkpointManager.isSavePointEnd(),
                "A rejected all-completed request must not look like a completed savepoint");
        Assertions.assertEquals(
                2,
                checkpointStorage.getAllCheckpoints(jobId + "").size(),
                "A rejected all-completed request must not persist any entry of its own: the"
                        + " natural finalization marker and the job's own checkpoint are all"
                        + " there is");
        Assertions.assertEquals(
                CheckpointType.CHECKPOINT_TYPE,
                readLatestCheckpoint(checkpointStorage, jobId, 1).getCheckpointType(),
                "The latest entry must stay the job's own last stored checkpoint, not a savepoint"
                        + " of a request that never happened");

        checkpointManager.clearCheckpointIfNeed(JobStatus.FINISHED);
        Assertions.assertTrue(
                checkpointStorage.getAllCheckpoints(jobId + "").isEmpty(),
                "Terminal cleanup must still delete the job's checkpoint data after the rejection");
    }

    /**
     * The durable completion marker of a finished pipeline is found through the job's own namespace
     * after a master switch. The skip decision has to be rebuilt from that marker, otherwise the
     * restored job deploys the finished sibling again and a later savepoint includes it.
     */
    @Test
    public void testMasterFailoverRestoreRebuildsTheCompletedPipelineSkipDecision()
            throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        // Pipeline 1 finished cleanly before a savepoint, so the fan-out persisted its
        // completed-point checkpoint under this job.
        storeCompletedCheckpoint(
                checkpointStorage,
                jobId,
                1,
                Barrier.PREPARE_CLOSE_BARRIER_ID,
                CheckpointType.COMPLETED_POINT_TYPE);
        // Pipeline 2 kept running and has an ordinary checkpoint to continue from.
        storeCompletedCheckpoint(checkpointStorage, jobId, 2, 6L, CheckpointType.CHECKPOINT_TYPE);

        CheckpointManager restoredManager =
                createCheckpointManager(
                        jobId,
                        true,
                        RestoreMode.NONE,
                        null,
                        true,
                        checkpointStorage,
                        new CheckpointConfig(),
                        2);

        Assertions.assertTrue(
                restoredManager.isCompletedBeforeRestore(1),
                "the completion marker found on the new master must keep the finished pipeline finished");
        Assertions.assertFalse(
                restoredManager.isCompletedBeforeRestore(2),
                "a pipeline with running state must be restored and run again");
        Assertions.assertEquals(
                new HashSet<>(Collections.singletonList(2)),
                restoredManager.selectSavepointCoordinators().keySet(),
                "the rebuilt skip decision must exclude the finished pipeline from the next savepoint");
        Assertions.assertEquals(
                7L,
                restoredManager.getCheckpointCoordinator(2).getCheckpointIdCounter().get(),
                "the restored pipeline must continue after its stored checkpoint");
        Assertions.assertEquals(
                1L,
                restoredManager.getCheckpointCoordinator(1).getCheckpointIdCounter().get(),
                "a completion marker is not a counter position and must stay at the initial value");
    }

    /**
     * A BATCH job can take a manual savepoint without periodic checkpointing, so the restore base
     * must be loaded even when {@code checkpointConfig.isCheckpointEnable()} is false. Otherwise
     * the stored savepoint state is ignored, the finished sibling loses its completion marker and
     * the restored job deploys it again.
     */
    @Test
    public void testSavepointRestoreLoadsStateWithoutPeriodicCheckpoints() throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        // Pipeline 1 finished cleanly before the savepoint and only left its durable marker.
        storeCompletedCheckpoint(
                checkpointStorage,
                jobId,
                1,
                Barrier.PREPARE_CLOSE_BARRIER_ID,
                CheckpointType.COMPLETED_POINT_TYPE);
        // Pipeline 2 kept running and its savepoint state is what the restore must resume. The
        // entries live in different pipeline namespaces and the assertions read them per
        // pipeline, so no wall-clock separation is needed.
        storeCompletedCheckpoint(checkpointStorage, jobId, 2, 4L, CheckpointType.SAVEPOINT_TYPE);

        CheckpointConfig config = new CheckpointConfig();
        config.setCheckpointEnable(false);
        Assertions.assertFalse(config.isCheckpointEnable());

        CheckpointManager restored =
                createCheckpointManager(
                        jobId,
                        true,
                        RestoreMode.SAVEPOINT,
                        jobId,
                        false,
                        checkpointStorage,
                        config,
                        2);

        Assertions.assertTrue(
                restored.isCompletedBeforeRestore(1),
                "the finished sibling must keep its skip decision when periodic checkpoints are off");
        Assertions.assertFalse(
                restored.isCompletedBeforeRestore(2),
                "a pipeline with savepoint state must be restored and run again");
        Assertions.assertEquals(
                5L,
                restored.getCheckpointCoordinator(2).getCheckpointIdCounter().get(),
                "the stored savepoint must still advance the restored checkpoint counter");
        Assertions.assertEquals(
                1L,
                restored.getCheckpointCoordinator(1).getCheckpointIdCounter().get(),
                "a completion marker is not a counter position and must stay at the initial value");
    }

    /**
     * A restore may only accept a pipeline without savepoint state when the savepoint carries the
     * durable completion marker for it. A periodic checkpoint of a pipeline that never completed
     * cleanly does not explain the missing savepoint state, so the restore fails closed instead of
     * running the pipeline again and replaying the data the source job already delivered.
     */
    @Test
    public void testSavepointRestoreFailsClosedWithoutCompletionProof() throws Exception {
        long jobId = (long) (Math.random() * 1000000L);
        CheckpointStorage checkpointStorage = createCheckpointStorage();
        storeCompletedCheckpoint(checkpointStorage, jobId, 1, 5L, CheckpointType.CHECKPOINT_TYPE);

        IllegalStateException failure =
                Assertions.assertThrows(
                        IllegalStateException.class,
                        () ->
                                createCheckpointManager(
                                        jobId,
                                        true,
                                        RestoreMode.SAVEPOINT,
                                        jobId,
                                        false,
                                        checkpointStorage,
                                        new CheckpointConfig(),
                                        1));
        Assertions.assertTrue(
                failure.getMessage().contains("No savepoint state was found")
                        && failure.getMessage().contains("no durable completion proof exists"),
                "the failure must lead with the user-facing fact and explain that the missing"
                        + " savepoint state is not accounted for: "
                        + failure.getMessage());
    }

    private CompletedCheckpoint completedCheckpoint(
            long jobId, int pipelineId, long checkpointId, CheckpointType checkpointType) {
        return new CompletedCheckpoint(
                jobId,
                pipelineId,
                checkpointId,
                Instant.now().toEpochMilli(),
                checkpointType,
                Instant.now().toEpochMilli(),
                new HashMap<>(),
                new HashMap<>());
    }

    private CompletedCheckpoint readLatestCheckpoint(
            CheckpointStorage checkpointStorage, long jobId, int pipelineId) throws Exception {
        PipelineState pipelineState =
                checkpointStorage.getLatestCheckpointByJobIdAndPipelineId(
                        String.valueOf(jobId), String.valueOf(pipelineId));
        if (pipelineState == null) {
            return null;
        }
        return new ProtoStuffSerializer()
                .deserialize(pipelineState.getStates(), CompletedCheckpoint.class);
    }
}
