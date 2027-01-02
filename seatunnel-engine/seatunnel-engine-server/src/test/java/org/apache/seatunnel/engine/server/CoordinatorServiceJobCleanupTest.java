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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.exception.JobException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.operation.SubmitJobOperation;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.mockito.Mockito;

import com.hazelcast.core.MemberLeftException;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.exception.RetryableHazelcastException;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doThrow;

class CoordinatorServiceJobCleanupTest extends AbstractSeaTunnelServerTest {

    @AfterEach
    void clearPendingCleanupRecords() {
        nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP).clear();
    }

    @Test
    void testCleanupRemovesStateWhenOwnerMatches() {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = System.currentTimeMillis();
        long initializationTimestamp = 100L;
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);
        String checkpointStateKey = "checkpoint_state_" + jobId;

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        runningJobInfoIMap.put(jobId, new JobInfo(initializationTimestamp, null));
        runningJobStateIMap.put(jobId, JobStatus.FINISHED);
        runningJobStateIMap.put(pipelineLocation, "pipeline");
        runningJobStateIMap.put(taskGroupLocation, "task");
        runningJobStateIMap.put(checkpointStateKey, "checkpoint");
        runningJobStateTimestampsIMap.put(jobId, new Long[JobStatus.values().length]);
        runningJobStateTimestampsIMap.put(pipelineLocation, new Long[1]);
        runningJobStateTimestampsIMap.put(taskGroupLocation, new Long[1]);

        pendingJobCleanupIMap.put(
                jobId,
                new JobCleanupRecord(
                        initializationTimestamp,
                        JobStatus.FINISHED,
                        stateKeys(jobId, pipelineLocation, taskGroupLocation, checkpointStateKey),
                        stateKeys(jobId, pipelineLocation, taskGroupLocation),
                        System.currentTimeMillis()));

        coordinatorService.runPendingJobCleanupOnce();

        Assertions.assertNull(runningJobInfoIMap.get(jobId));
        Assertions.assertNull(runningJobStateIMap.get(jobId));
        Assertions.assertNull(runningJobStateIMap.get(pipelineLocation));
        Assertions.assertNull(runningJobStateIMap.get(taskGroupLocation));
        Assertions.assertNull(runningJobStateIMap.get(checkpointStateKey));
        Assertions.assertNull(runningJobStateTimestampsIMap.get(jobId));
        Assertions.assertNull(runningJobStateTimestampsIMap.get(pipelineLocation));
        Assertions.assertNull(runningJobStateTimestampsIMap.get(taskGroupLocation));
        Assertions.assertFalse(pendingJobCleanupIMap.containsKey(jobId));
    }

    @Test
    void testCleanupSkipsStateWhenOwnerChanged() {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = System.currentTimeMillis();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        runningJobInfoIMap.put(jobId, new JobInfo(200L, null));
        runningJobStateIMap.put(jobId, JobStatus.RUNNING);
        runningJobStateIMap.put(pipelineLocation, "pipeline");
        runningJobStateIMap.put(taskGroupLocation, "task");
        runningJobStateTimestampsIMap.put(jobId, new Long[JobStatus.values().length]);
        runningJobStateTimestampsIMap.put(pipelineLocation, new Long[1]);
        runningJobStateTimestampsIMap.put(taskGroupLocation, new Long[1]);

        pendingJobCleanupIMap.put(
                jobId,
                new JobCleanupRecord(
                        100L,
                        JobStatus.FINISHED,
                        stateKeys(jobId, pipelineLocation, taskGroupLocation),
                        stateKeys(jobId, pipelineLocation, taskGroupLocation),
                        System.currentTimeMillis()));

        coordinatorService.runPendingJobCleanupOnce();

        Assertions.assertNotNull(runningJobInfoIMap.get(jobId));
        Assertions.assertEquals(JobStatus.RUNNING, runningJobStateIMap.get(jobId));
        Assertions.assertNotNull(runningJobStateIMap.get(pipelineLocation));
        Assertions.assertNotNull(runningJobStateIMap.get(taskGroupLocation));
        Assertions.assertNotNull(runningJobStateTimestampsIMap.get(jobId));
        Assertions.assertNotNull(runningJobStateTimestampsIMap.get(pipelineLocation));
        Assertions.assertNotNull(runningJobStateTimestampsIMap.get(taskGroupLocation));
        Assertions.assertFalse(pendingJobCleanupIMap.containsKey(jobId));
    }

    @Test
    void testCleanupRemovesStateWhenOwnerMissing() {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = System.currentTimeMillis();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);
        String checkpointStateKey = "checkpoint_state_" + jobId;

        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        runningJobStateIMap.put(jobId, JobStatus.FINISHED);
        runningJobStateIMap.put(pipelineLocation, "pipeline");
        runningJobStateIMap.put(taskGroupLocation, "task");
        runningJobStateIMap.put(checkpointStateKey, "checkpoint");
        runningJobStateTimestampsIMap.put(jobId, new Long[JobStatus.values().length]);
        runningJobStateTimestampsIMap.put(pipelineLocation, new Long[1]);
        runningJobStateTimestampsIMap.put(taskGroupLocation, new Long[1]);

        pendingJobCleanupIMap.put(
                jobId,
                new JobCleanupRecord(
                        100L,
                        JobStatus.FINISHED,
                        stateKeys(jobId, pipelineLocation, taskGroupLocation, checkpointStateKey),
                        stateKeys(jobId, pipelineLocation, taskGroupLocation),
                        System.currentTimeMillis()));

        coordinatorService.runPendingJobCleanupOnce();

        Assertions.assertNull(runningJobStateIMap.get(jobId));
        Assertions.assertNull(runningJobStateIMap.get(pipelineLocation));
        Assertions.assertNull(runningJobStateIMap.get(taskGroupLocation));
        Assertions.assertNull(runningJobStateIMap.get(checkpointStateKey));
        Assertions.assertNull(runningJobStateTimestampsIMap.get(jobId));
        Assertions.assertNull(runningJobStateTimestampsIMap.get(pipelineLocation));
        Assertions.assertNull(runningJobStateTimestampsIMap.get(taskGroupLocation));
        Assertions.assertFalse(pendingJobCleanupIMap.containsKey(jobId));
    }

    @Test
    void testSubmitBlockedWhenCleanupStillPending() {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = System.currentTimeMillis();
        long initializationTimestamp = 100L;

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        runningJobInfoIMap.put(jobId, new JobInfo(initializationTimestamp, null));
        runningJobStateIMap.put(jobId, JobStatus.FINISHED);
        pendingJobCleanupIMap.put(
                jobId,
                new JobCleanupRecord(
                        initializationTimestamp,
                        JobStatus.FINISHED,
                        stateKeys(jobId),
                        stateKeys(jobId),
                        System.currentTimeMillis()));

        CompletionException exception =
                Assertions.assertThrows(
                        CompletionException.class,
                        () -> coordinatorService.submitJob(jobId, null, false).join());
        Assertions.assertInstanceOf(JobException.class, exception.getCause());
        Assertions.assertTrue(
                exception.getCause().getMessage().contains("waiting for terminal state cleanup"));
        Assertions.assertEquals(
                initializationTimestamp,
                runningJobInfoIMap.get(jobId).getInitializationTimestamp(),
                "failed submit must not delete the retained cleanup owner");
        Assertions.assertTrue(
                pendingJobCleanupIMap.containsKey(jobId),
                "failed submit must not consume the pending cleanup record");
    }

    @Test
    void testSubmitBlockedWhenCleanupStillPendingOnOperationThread() {
        long jobId = System.currentTimeMillis();
        long initializationTimestamp = 100L;

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        runningJobInfoIMap.put(jobId, new JobInfo(initializationTimestamp, null));
        runningJobStateIMap.put(jobId, JobStatus.FINISHED);
        pendingJobCleanupIMap.put(
                jobId,
                new JobCleanupRecord(
                        initializationTimestamp,
                        JobStatus.FINISHED,
                        stateKeys(jobId),
                        stateKeys(jobId),
                        System.currentTimeMillis()));

        CompletionException exception =
                Assertions.assertThrows(
                        CompletionException.class,
                        () ->
                                NodeEngineUtil.sendOperationToMasterNode(
                                                nodeEngine,
                                                new SubmitJobOperation(
                                                        jobId, createJobData(jobId, false), false))
                                        .join());
        Assertions.assertInstanceOf(JobException.class, exception.getCause());
        Assertions.assertTrue(
                exception.getCause().getMessage().contains("waiting for terminal state cleanup"));
    }

    @Test
    void testSubmitStartWithSavePointAllowedWhenCleanupStillPending() {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = System.currentTimeMillis();
        long initializationTimestamp = 100L;

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        runningJobInfoIMap.put(jobId, new JobInfo(initializationTimestamp, null));
        runningJobStateIMap.put(jobId, JobStatus.FINISHED);
        pendingJobCleanupIMap.put(
                jobId,
                new JobCleanupRecord(
                        initializationTimestamp,
                        JobStatus.FINISHED,
                        stateKeys(jobId),
                        stateKeys(jobId),
                        System.currentTimeMillis()));

        Assertions.assertDoesNotThrow(
                () -> coordinatorService.submitJob(jobId, createJobData(jobId, true), true).join());
    }

    @Test
    void testSubmitStartWithSavePointClearsStaleTerminalState() {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = System.currentTimeMillis();
        long initializationTimestamp = 100L;

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        runningJobInfoIMap.put(jobId, new JobInfo(initializationTimestamp, null));
        runningJobStateIMap.put(jobId, JobStatus.SAVEPOINT_DONE);
        runningJobStateTimestampsIMap.put(jobId, new Long[JobStatus.values().length]);
        pendingJobCleanupIMap.put(
                jobId,
                new JobCleanupRecord(
                        initializationTimestamp,
                        JobStatus.SAVEPOINT_DONE,
                        stateKeys(jobId),
                        stateKeys(jobId),
                        System.currentTimeMillis()));

        Assertions.assertDoesNotThrow(
                () ->
                        coordinatorService
                                .submitJob(
                                        jobId,
                                        createJobData(jobId, true, "stream_fake_to_console.conf"),
                                        true)
                                .join());

        Assertions.assertFalse(
                pendingJobCleanupIMap.containsKey(jobId),
                "restore submit should consume stale pending cleanup record");
        Assertions.assertNotEquals(JobStatus.SAVEPOINT_DONE, runningJobStateIMap.get(jobId));
    }

    @Test
    void testDelayedOrphanCleanupIsScheduledWhenMonitorServiceUnavailable() {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = System.currentTimeMillis();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);

        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        runningJobStateIMap.put(jobId, JobStatus.FINISHED);
        runningJobStateIMap.put(pipelineLocation, "pipeline");
        runningJobStateIMap.put(taskGroupLocation, "task");
        runningJobStateTimestampsIMap.put(jobId, new Long[JobStatus.values().length]);
        runningJobStateTimestampsIMap.put(pipelineLocation, new Long[1]);
        runningJobStateTimestampsIMap.put(taskGroupLocation, new Long[1]);

        JobCleanupRecord cleanupRecord =
                new JobCleanupRecord(
                        100L,
                        JobStatus.FINISHED,
                        stateKeys(jobId, pipelineLocation, taskGroupLocation),
                        stateKeys(jobId, pipelineLocation, taskGroupLocation),
                        System.currentTimeMillis());
        pendingJobCleanupIMap.put(jobId, cleanupRecord);

        ScheduledExecutorService monitorService = server.getMonitorService();
        server.getSeaTunnelConfig().getEngineConfig().setStateCleanupDelayMillis(50L);
        ReflectionUtils.setField(server, "monitorService", null);
        try {
            coordinatorService.schedulePendingJobCleanup(jobId, cleanupRecord);

            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertFalse(pendingJobCleanupIMap.containsKey(jobId));
                                Assertions.assertFalse(runningJobStateIMap.containsKey(jobId));
                                Assertions.assertFalse(
                                        runningJobStateIMap.containsKey(pipelineLocation));
                                Assertions.assertFalse(
                                        runningJobStateIMap.containsKey(taskGroupLocation));
                                Assertions.assertFalse(
                                        runningJobStateTimestampsIMap.containsKey(jobId));
                                Assertions.assertFalse(
                                        runningJobStateTimestampsIMap.containsKey(
                                                pipelineLocation));
                                Assertions.assertFalse(
                                        runningJobStateTimestampsIMap.containsKey(
                                                taskGroupLocation));
                            });
        } finally {
            ReflectionUtils.setField(server, "monitorService", monitorService);
            server.getSeaTunnelConfig().getEngineConfig().setStateCleanupDelayMillis(0L);
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testTerminalZombieJobWithoutCleanupRecordPersistsHistoryAndRemovesState()
            throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = System.currentTimeMillis();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);
        String checkpointStateKey = "checkpoint_state_" + jobId + "_1";

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);

        Data jobData = createJobData(jobId, false, "stream_fake_to_console.conf");
        runningJobInfoIMap.put(jobId, new JobInfo(100L, jobData));
        runningJobStateIMap.put(jobId, JobStatus.CANCELED);
        runningJobStateIMap.put(pipelineLocation, "pipeline");
        runningJobStateIMap.put(taskGroupLocation, "task");
        runningJobStateIMap.put(checkpointStateKey, "checkpoint");

        Long[] jobStateTimestamps = new Long[JobStatus.values().length];
        jobStateTimestamps[JobStatus.SCHEDULED.ordinal()] = 10L;
        jobStateTimestamps[JobStatus.CANCELED.ordinal()] = 20L;
        runningJobStateTimestampsIMap.put(jobId, jobStateTimestamps);
        runningJobStateTimestampsIMap.put(pipelineLocation, new Long[1]);
        runningJobStateTimestampsIMap.put(taskGroupLocation, new Long[1]);
        storeCheckpoint(jobId);
        server.getCheckpointMonitorService()
                .onCheckpointTriggered(
                        jobId,
                        1,
                        1,
                        CheckpointType.COMPLETED_POINT_TYPE,
                        System.currentTimeMillis(),
                        1);
        Assertions.assertFalse(
                server.getCheckpointService()
                        .getCheckpointStorage()
                        .getAllCheckpoints(String.valueOf(jobId))
                        .isEmpty());
        Assertions.assertTrue(server.getCheckpointMonitorService().getOverview(jobId).isPresent());

        Method method =
                CoordinatorService.class.getDeclaredMethod(
                        "restoreJobFromMasterActiveSwitch", Long.class, JobInfo.class);
        method.setAccessible(true);

        method.invoke(coordinatorService, jobId, runningJobInfoIMap.get(jobId));

        Assertions.assertFalse(runningJobInfoIMap.containsKey(jobId));
        Assertions.assertFalse(runningJobStateIMap.containsKey(jobId));
        Assertions.assertFalse(runningJobStateIMap.containsKey(pipelineLocation));
        Assertions.assertFalse(runningJobStateIMap.containsKey(taskGroupLocation));
        Assertions.assertFalse(runningJobStateIMap.containsKey(checkpointStateKey));
        Assertions.assertFalse(runningJobStateTimestampsIMap.containsKey(jobId));
        Assertions.assertFalse(runningJobStateTimestampsIMap.containsKey(pipelineLocation));
        Assertions.assertFalse(runningJobStateTimestampsIMap.containsKey(taskGroupLocation));
        Assertions.assertNotNull(coordinatorService.getJobHistoryService().getJobDAGInfo(jobId));
        Assertions.assertEquals(
                JobStatus.CANCELED,
                coordinatorService.getJobHistoryService().getJobDetailState(jobId).getJobStatus());
        Assertions.assertTrue(
                server.getCheckpointService()
                        .getCheckpointStorage()
                        .getAllCheckpoints(String.valueOf(jobId))
                        .isEmpty());
        Assertions.assertFalse(server.getCheckpointMonitorService().getOverview(jobId).isPresent());
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testTerminalZombieCanceledJobRetainsCheckpointWhenJobEnvOverrideEnabled()
            throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = System.currentTimeMillis();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);
        String checkpointStateKey = "checkpoint_state_" + jobId + "_retain";

        server.getSeaTunnelConfig()
                .getEngineConfig()
                .getCheckpointConfig()
                .setRetainAfterJobCancelled(false);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);

        Map<String, Object> envOptions = new HashMap<>();
        envOptions.put(EnvCommonOptions.CHECKPOINT_INTERVAL.key(), 10000L);
        envOptions.put(EnvCommonOptions.CHECKPOINT_RETAIN_AFTER_JOB_CANCELLED.key(), true);
        Data jobData = createJobData(jobId, false, "stream_fake_to_console.conf", envOptions);
        runningJobInfoIMap.put(jobId, new JobInfo(100L, jobData));
        runningJobStateIMap.put(jobId, JobStatus.CANCELED);
        runningJobStateIMap.put(pipelineLocation, "pipeline");
        runningJobStateIMap.put(taskGroupLocation, "task");
        runningJobStateIMap.put(checkpointStateKey, "checkpoint");

        Long[] jobStateTimestamps = new Long[JobStatus.values().length];
        jobStateTimestamps[JobStatus.SCHEDULED.ordinal()] = 10L;
        jobStateTimestamps[JobStatus.CANCELED.ordinal()] = 20L;
        runningJobStateTimestampsIMap.put(jobId, jobStateTimestamps);
        runningJobStateTimestampsIMap.put(pipelineLocation, new Long[1]);
        runningJobStateTimestampsIMap.put(taskGroupLocation, new Long[1]);
        storeCheckpoint(jobId);

        Method method =
                CoordinatorService.class.getDeclaredMethod(
                        "restoreJobFromMasterActiveSwitch", Long.class, JobInfo.class);
        method.setAccessible(true);
        method.invoke(coordinatorService, jobId, runningJobInfoIMap.get(jobId));

        Assertions.assertTrue(
                server.getCheckpointService()
                                .getCheckpointStorage()
                                .getAllCheckpoints(String.valueOf(jobId))
                                .size()
                        > 0,
                "job-level env override should retain checkpoint data even when cluster default is false");
    }

    @Test
    void testRestoreUsesProvidedJobInfoInitializationTimestamp() throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = System.currentTimeMillis();
        long initializationTimestamp = 100L;

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);

        JobInfo jobInfo =
                new JobInfo(
                        initializationTimestamp,
                        createJobData(jobId, false, "stream_fake_to_console.conf"));
        runningJobInfoIMap.put(jobId, jobInfo);
        runningJobStateIMap.put(jobId, JobStatus.RUNNING);

        IMap<Long, JobInfo> spiedRunningJobInfoIMap = Mockito.spy(runningJobInfoIMap);
        doThrow(new RetryableHazelcastException("loading"))
                .when(spiedRunningJobInfoIMap)
                .get(jobId);
        ReflectionUtils.setField(coordinatorService, "runningJobInfoIMap", spiedRunningJobInfoIMap);

        try {
            invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);
        } finally {
            ReflectionUtils.setField(coordinatorService, "runningJobInfoIMap", runningJobInfoIMap);
        }

        Long[] jobStateTimestamps = runningJobStateTimestampsIMap.get(jobId);
        Assertions.assertNotNull(jobStateTimestamps);
        Assertions.assertEquals(
                initializationTimestamp, jobStateTimestamps[JobStatus.INITIALIZING.ordinal()]);
        Assertions.assertTrue(
                coordinatorService.getPendingJobQueue().contains(jobId)
                        || getRunningJobMasterMap(coordinatorService).containsKey(jobId));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testMasterSwitchReconcilesNonTerminalJobWhenAllPipelinesAlreadyFinishedAndReleasesSlots()
            throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation coordinatorTaskGroup = new TaskGroupLocation(jobId, 1, 1L);
        TaskGroupLocation workerTaskGroup = new TaskGroupLocation(jobId, 1, 2L);
        String checkpointStateKey = "checkpoint_state_" + jobId + "_1";

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);

        List<SlotProfile> allocatedSlots =
                coordinatorService
                        .getResourceManager()
                        .applyResources(
                                jobId,
                                Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        Assertions.assertEquals(2, allocatedSlots.size());
        Map<TaskGroupLocation, SlotProfile> ownedSlots = new HashMap<>();
        ownedSlots.put(coordinatorTaskGroup, allocatedSlots.get(0));
        ownedSlots.put(workerTaskGroup, allocatedSlots.get(1));
        ownedSlotProfilesIMap.put(pipelineLocation, ownedSlots);

        Map<String, Object> envOptions = new HashMap<>();
        envOptions.put(EnvCommonOptions.CHECKPOINT_INTERVAL.key(), 5000L);
        Data jobData = createJobData(jobId, false, "batch_fake_to_console.conf", envOptions);
        JobInfo jobInfo = new JobInfo(100L, jobData);
        runningJobInfoIMap.put(jobId, jobInfo);
        runningJobStateIMap.put(jobId, JobStatus.RUNNING);
        runningJobStateIMap.put(pipelineLocation, PipelineStatus.FINISHED);
        runningJobStateIMap.put(coordinatorTaskGroup, "FINISHED");
        runningJobStateIMap.put(workerTaskGroup, "FINISHED");
        runningJobStateIMap.put(checkpointStateKey, "FINISHED");

        Long[] jobStateTimestamps = new Long[JobStatus.values().length];
        jobStateTimestamps[JobStatus.INITIALIZING.ordinal()] = 100L;
        jobStateTimestamps[JobStatus.SCHEDULED.ordinal()] = 200L;
        jobStateTimestamps[JobStatus.RUNNING.ordinal()] = 300L;
        runningJobStateTimestampsIMap.put(jobId, jobStateTimestamps);
        runningJobStateTimestampsIMap.put(pipelineLocation, new Long[1]);
        runningJobStateTimestampsIMap.put(coordinatorTaskGroup, new Long[1]);
        runningJobStateTimestampsIMap.put(workerTaskGroup, new Long[1]);

        storeCheckpoint(jobId);
        server.getCheckpointMonitorService()
                .onCheckpointTriggered(
                        jobId,
                        1,
                        1,
                        CheckpointType.COMPLETED_POINT_TYPE,
                        System.currentTimeMillis(),
                        1);

        invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);

        Assertions.assertEquals(JobStatus.FINISHED, coordinatorService.getJobStatus(jobId));
        JobHistoryService.JobState historyState =
                coordinatorService.getJobHistoryService().getJobDetailState(jobId);
        Assertions.assertNotNull(historyState);
        Assertions.assertEquals(JobStatus.FINISHED, historyState.getJobStatus());
        Assertions.assertNotNull(historyState.getFinishTime());
        Assertions.assertNotNull(coordinatorService.getJobHistoryService().getJobDAGInfo(jobId));

        Assertions.assertFalse(ownedSlotProfilesIMap.containsKey(pipelineLocation));
        Assertions.assertEquals(
                0,
                Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                        .filter(slot -> slot.getOwnerJobID() == jobId)
                        .count(),
                "worker must release all slots held for the reconciled finished job");
        Assertions.assertFalse(runningJobInfoIMap.containsKey(jobId));
        Assertions.assertFalse(runningJobStateIMap.containsKey(jobId));
        Assertions.assertFalse(runningJobStateIMap.containsKey(pipelineLocation));
        Assertions.assertFalse(runningJobStateIMap.containsKey(checkpointStateKey));
        Assertions.assertFalse(runningJobStateTimestampsIMap.containsKey(jobId));
        Assertions.assertFalse(coordinatorService.getPendingJobQueue().contains(jobId));
        Assertions.assertFalse(getRunningJobMasterMap(coordinatorService).containsKey(jobId));
        Assertions.assertTrue(
                server.getCheckpointService()
                        .getCheckpointStorage()
                        .getAllCheckpoints(String.valueOf(jobId))
                        .isEmpty());
        Assertions.assertFalse(server.getCheckpointMonitorService().getOverview(jobId).isPresent());
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testMasterSwitchReconcilesDoingSavepointJobToSavepointDoneWhenAllPipelinesFinished()
            throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation pipeline1 = new PipelineLocation(jobId, 1);
        PipelineLocation pipeline2 = new PipelineLocation(jobId, 2);
        TaskGroupLocation taskGroup1 = new TaskGroupLocation(jobId, 1, 1L);
        TaskGroupLocation taskGroup2 = new TaskGroupLocation(jobId, 2, 2L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);

        List<SlotProfile> allocatedSlots =
                coordinatorService
                        .getResourceManager()
                        .applyResources(
                                jobId,
                                Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        ownedSlotProfilesIMap.put(pipeline1, slotProfileMap(taskGroup1, allocatedSlots.get(0)));
        ownedSlotProfilesIMap.put(pipeline2, slotProfileMap(taskGroup2, allocatedSlots.get(1)));

        Data jobData = createJobData(jobId, false, "stream_fake_to_console.conf");
        JobInfo jobInfo = new JobInfo(100L, jobData);
        runningJobInfoIMap.put(jobId, jobInfo);
        runningJobStateIMap.put(jobId, JobStatus.DOING_SAVEPOINT);
        runningJobStateIMap.put(pipeline1, PipelineStatus.FINISHED);
        runningJobStateIMap.put(pipeline2, PipelineStatus.FINISHED);
        runningJobStateTimestampsIMap.put(jobId, new Long[JobStatus.values().length]);
        storeCheckpoint(jobId);

        invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);

        Assertions.assertEquals(JobStatus.SAVEPOINT_DONE, coordinatorService.getJobStatus(jobId));
        Assertions.assertFalse(ownedSlotProfilesIMap.containsKey(pipeline1));
        Assertions.assertFalse(ownedSlotProfilesIMap.containsKey(pipeline2));
        Assertions.assertEquals(
                0,
                Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                        .filter(slot -> slot.getOwnerJobID() == jobId)
                        .count());
        Assertions.assertFalse(
                server.getCheckpointService()
                        .getCheckpointStorage()
                        .getAllCheckpoints(String.valueOf(jobId))
                        .isEmpty(),
                "savepoint data must be retained when reconciling DOING_SAVEPOINT to SAVEPOINT_DONE");
    }

    @Test
    void testMasterSwitchReleasesLeftoverSlotsForSkippedFinishedPipelineInMultiPipelineJob()
            throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation finishedPipeline = new PipelineLocation(jobId, 1);
        PipelineLocation runningPipeline = new PipelineLocation(jobId, 2);
        TaskGroupLocation finishedTaskGroup = new TaskGroupLocation(jobId, 1, 1L);
        TaskGroupLocation runningTaskGroup = new TaskGroupLocation(jobId, 2, 2L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);

        List<SlotProfile> allocatedSlots =
                coordinatorService
                        .getResourceManager()
                        .applyResources(
                                jobId,
                                Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        SlotProfile finishedSlot = allocatedSlots.get(0);
        SlotProfile runningSlot = allocatedSlots.get(1);
        ownedSlotProfilesIMap.put(
                finishedPipeline, slotProfileMap(finishedTaskGroup, finishedSlot));
        ownedSlotProfilesIMap.put(runningPipeline, slotProfileMap(runningTaskGroup, runningSlot));

        Data jobData =
                createJobData(jobId, false, "stream_two_pipelines_savepoint_partial_failure.conf");
        JobInfo jobInfo = new JobInfo(100L, jobData);
        runningJobInfoIMap.put(jobId, jobInfo);
        runningJobStateIMap.put(jobId, JobStatus.RUNNING);
        runningJobStateIMap.put(finishedPipeline, PipelineStatus.FINISHED);
        runningJobStateIMap.put(runningPipeline, PipelineStatus.RUNNING);

        ResourceManager originalResourceManager = coordinatorService.getResourceManager();
        ResourceManager spiedResourceManager = Mockito.spy(originalResourceManager);
        ReflectionUtils.setField(coordinatorService, "resourceManager", spiedResourceManager);
        try {
            invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);

            Mockito.verify(spiedResourceManager, Mockito.times(1))
                    .releaseResources(
                            Mockito.eq(jobId), Mockito.eq(Collections.singletonList(finishedSlot)));
            Mockito.verify(spiedResourceManager, Mockito.never())
                    .releaseResources(
                            Mockito.eq(jobId), Mockito.eq(Collections.singletonList(runningSlot)));
            Assertions.assertFalse(ownedSlotProfilesIMap.containsKey(finishedPipeline));
            Assertions.assertTrue(ownedSlotProfilesIMap.containsKey(runningPipeline));
            Assertions.assertFalse(
                    Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                            .anyMatch(slot -> slot.equals(finishedSlot)),
                    "skipped FINISHED pipeline slots must be released during partial restore");
            Assertions.assertTrue(
                    Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                            .anyMatch(slot -> slot.equals(runningSlot)),
                    "active RUNNING pipeline slots must remain intact for reuse");
            Assertions.assertTrue(
                    coordinatorService.getPendingJobQueue().contains(jobId)
                            || getRunningJobMasterMap(coordinatorService).containsKey(jobId));
        } finally {
            ReflectionUtils.setField(
                    coordinatorService, "resourceManager", originalResourceManager);
            coordinatorService.getPendingJobQueue().removeById(jobId);
            JobMaster activeMaster = getRunningJobMasterMap(coordinatorService).remove(jobId);
            if (activeMaster != null) {
                activeMaster.interrupt();
            }
            coordinatorService
                    .getResourceManager()
                    .releaseResources(jobId, Collections.singletonList(runningSlot))
                    .join();
            ownedSlotProfilesIMap.remove(runningPipeline);
            runningJobInfoIMap.remove(jobId);
            runningJobStateIMap.remove(jobId);
            runningJobStateIMap.remove(finishedPipeline);
            runningJobStateIMap.remove(runningPipeline);
        }
    }

    @Test
    void testTerminalZombieJobWithRemainingSlotsReleasesWorkerSlotsOnMasterSwitch()
            throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);

        List<SlotProfile> allocatedSlots =
                coordinatorService
                        .getResourceManager()
                        .applyResources(
                                jobId,
                                Collections.singletonList(new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        ownedSlotProfilesIMap.put(
                pipelineLocation, slotProfileMap(taskGroupLocation, allocatedSlots.get(0)));

        Data jobData = createJobData(jobId, false, "batch_fake_to_console.conf");
        JobInfo jobInfo = new JobInfo(100L, jobData);
        runningJobInfoIMap.put(jobId, jobInfo);
        runningJobStateIMap.put(jobId, JobStatus.FINISHED);
        runningJobStateIMap.put(pipelineLocation, PipelineStatus.FINISHED);
        Long[] jobStateTimestamps = new Long[JobStatus.values().length];
        jobStateTimestamps[JobStatus.SCHEDULED.ordinal()] = 10L;
        jobStateTimestamps[JobStatus.FINISHED.ordinal()] = 20L;
        runningJobStateTimestampsIMap.put(jobId, jobStateTimestamps);

        invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);

        Assertions.assertEquals(JobStatus.FINISHED, coordinatorService.getJobStatus(jobId));
        Assertions.assertFalse(ownedSlotProfilesIMap.containsKey(pipelineLocation));
        Assertions.assertEquals(
                0,
                Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                        .filter(slot -> slot.getOwnerJobID() == jobId)
                        .count());
        Assertions.assertFalse(runningJobInfoIMap.containsKey(jobId));
    }

    @Test
    void testTerminalJobWithPendingCleanupRecordAndRemainingSlotsReleasesWorkerSlotsOnMasterSwitch()
            throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        List<SlotProfile> allocatedSlots =
                coordinatorService
                        .getResourceManager()
                        .applyResources(
                                jobId,
                                Collections.singletonList(new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        ownedSlotProfilesIMap.put(
                pipelineLocation, slotProfileMap(taskGroupLocation, allocatedSlots.get(0)));

        Data jobData = createJobData(jobId, false, "batch_fake_to_console.conf");
        JobInfo jobInfo = new JobInfo(100L, jobData);
        runningJobInfoIMap.put(jobId, jobInfo);
        runningJobStateIMap.put(jobId, JobStatus.FINISHED);
        pendingJobCleanupIMap.put(
                jobId,
                new JobCleanupRecord(
                        100L,
                        JobStatus.FINISHED,
                        stateKeys(jobId, pipelineLocation),
                        stateKeys(jobId, pipelineLocation),
                        System.currentTimeMillis()));

        try {
            invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);

            Assertions.assertFalse(ownedSlotProfilesIMap.containsKey(pipelineLocation));
            Assertions.assertEquals(
                    0,
                    Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                            .filter(slot -> slot.getOwnerJobID() == jobId)
                            .count(),
                    "terminal job with pending cleanup record must still release remaining worker"
                            + " slots on master switch");
        } finally {
            pendingJobCleanupIMap.remove(jobId);
            runningJobInfoIMap.remove(jobId);
            runningJobStateIMap.remove(jobId);
        }
    }

    @Test
    void testReconcileRetriesSlotReleaseAfterMemberLeftException() throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);

        ResourceManager originalResourceManager = coordinatorService.getResourceManager();
        List<SlotProfile> allocatedSlots =
                originalResourceManager
                        .applyResources(
                                jobId,
                                Collections.singletonList(new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        ownedSlotProfilesIMap.put(
                pipelineLocation, slotProfileMap(taskGroupLocation, allocatedSlots.get(0)));

        Data jobData = createJobData(jobId, false, "batch_fake_to_console.conf");
        JobInfo jobInfo = new JobInfo(100L, jobData);
        runningJobInfoIMap.put(jobId, jobInfo);
        runningJobStateIMap.put(jobId, JobStatus.RUNNING);
        runningJobStateIMap.put(pipelineLocation, PipelineStatus.FINISHED);
        runningJobStateTimestampsIMap.put(jobId, new Long[JobStatus.values().length]);

        AtomicInteger releaseAttempts = new AtomicInteger();
        ResourceManager spiedResourceManager = Mockito.spy(originalResourceManager);
        Mockito.doAnswer(
                        invocation -> {
                            if (releaseAttempts.getAndIncrement() == 0) {
                                CompletableFuture<Void> failed = new CompletableFuture<>();
                                failed.completeExceptionally(
                                        new MemberLeftException("worker departed mid-release"));
                                return failed;
                            }
                            return invocation.callRealMethod();
                        })
                .when(spiedResourceManager)
                .releaseResources(Mockito.eq(jobId), Mockito.anyList());

        ReflectionUtils.setField(coordinatorService, "resourceManager", spiedResourceManager);
        try {
            invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);
        } finally {
            ReflectionUtils.setField(
                    coordinatorService, "resourceManager", originalResourceManager);
        }

        Assertions.assertEquals(2, releaseAttempts.get());
        Assertions.assertEquals(JobStatus.FINISHED, coordinatorService.getJobStatus(jobId));
        Assertions.assertFalse(ownedSlotProfilesIMap.containsKey(pipelineLocation));
        Assertions.assertEquals(
                0,
                Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                        .filter(slot -> slot.getOwnerJobID() == jobId)
                        .count());
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testReconcileRetainsCleanupRecordAcrossFailedSweepsAndReusesSlotWithoutMutatingHistory()
            throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        long followUpJobId =
                instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        ResourceManager originalResourceManager = coordinatorService.getResourceManager();
        List<SlotProfile> allocatedSlots =
                originalResourceManager
                        .applyResources(
                                jobId,
                                Collections.singletonList(new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        SlotProfile leakedSlot = allocatedSlots.get(0);
        ownedSlotProfilesIMap.put(pipelineLocation, slotProfileMap(taskGroupLocation, leakedSlot));

        Data jobData = createJobData(jobId, false, "batch_fake_to_console.conf");
        JobInfo jobInfo = new JobInfo(100L, jobData);
        runningJobInfoIMap.put(jobId, jobInfo);
        runningJobStateIMap.put(jobId, JobStatus.RUNNING);
        runningJobStateIMap.put(pipelineLocation, PipelineStatus.FINISHED);
        Long[] timestamps = new Long[JobStatus.values().length];
        timestamps[JobStatus.INITIALIZING.ordinal()] = 100L;
        timestamps[JobStatus.SCHEDULED.ordinal()] = 200L;
        timestamps[JobStatus.RUNNING.ordinal()] = 300L;
        runningJobStateTimestampsIMap.put(jobId, timestamps);

        ResourceManager failingResourceManager = Mockito.spy(originalResourceManager);
        Mockito.doAnswer(
                        invocation -> {
                            CompletableFuture<Void> failed = new CompletableFuture<>();
                            failed.completeExceptionally(
                                    new IllegalStateException(
                                            "worker temporarily unable to answer"));
                            return failed;
                        })
                .when(failingResourceManager)
                .releaseResources(Mockito.eq(jobId), Mockito.anyList());

        List<SlotProfile> followUpSlots = Collections.emptyList();
        try {
            ReflectionUtils.setField(coordinatorService, "resourceManager", failingResourceManager);

            // Sweep 1 (master switch reconcile): release fails -> job is terminalized in history,
            // but runningJobInfoIMap, pendingJobCleanupIMap and ownedSlotProfilesIMap are retained.
            invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);

            JobHistoryService.JobState historyAfterSweep1 =
                    coordinatorService.getJobHistoryService().getJobDetailState(jobId);
            Assertions.assertNotNull(historyAfterSweep1);
            Assertions.assertEquals(JobStatus.FINISHED, historyAfterSweep1.getJobStatus());
            Assertions.assertNotNull(historyAfterSweep1.getFinishTime());
            Assertions.assertTrue(
                    runningJobInfoIMap.containsKey(jobId),
                    "runningJobInfoIMap must remain discoverable while slots are unreleased");
            Assertions.assertTrue(
                    pendingJobCleanupIMap.containsKey(jobId),
                    "pendingJobCleanupIMap must retain a durable cleanup record");
            Assertions.assertTrue(ownedSlotProfilesIMap.containsKey(pipelineLocation));
            Assertions.assertEquals(
                    1,
                    Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                            .filter(slot -> slot.getOwnerJobID() == jobId)
                            .count());

            // Sweep 2 (subsequent pending cleanup sweep while worker is still unavailable):
            // record and slot ownership stay retained and terminal history does not change.
            coordinatorService.runPendingJobCleanupOnce();

            Assertions.assertTrue(runningJobInfoIMap.containsKey(jobId));
            Assertions.assertTrue(pendingJobCleanupIMap.containsKey(jobId));
            Assertions.assertTrue(ownedSlotProfilesIMap.containsKey(pipelineLocation));
            JobHistoryService.JobState historyAfterSweep2 =
                    coordinatorService.getJobHistoryService().getJobDetailState(jobId);
            Assertions.assertEquals(
                    historyAfterSweep1.getJobStatus(), historyAfterSweep2.getJobStatus());
            Assertions.assertEquals(
                    historyAfterSweep1.getSubmitTime(), historyAfterSweep2.getSubmitTime());
            Assertions.assertEquals(
                    historyAfterSweep1.getStartTime(), historyAfterSweep2.getStartTime());
            Assertions.assertEquals(
                    historyAfterSweep1.getFinishTime(), historyAfterSweep2.getFinishTime());

            // Worker becomes reachable again -> Sweep 3 releases the slot and cleans all maps.
            ReflectionUtils.setField(
                    coordinatorService, "resourceManager", originalResourceManager);
            coordinatorService.runPendingJobCleanupOnce();

            Assertions.assertFalse(ownedSlotProfilesIMap.containsKey(pipelineLocation));
            Assertions.assertFalse(runningJobInfoIMap.containsKey(jobId));
            Assertions.assertFalse(runningJobStateIMap.containsKey(jobId));
            Assertions.assertFalse(runningJobStateTimestampsIMap.containsKey(jobId));
            Assertions.assertFalse(pendingJobCleanupIMap.containsKey(jobId));
            Assertions.assertEquals(
                    0,
                    Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                            .filter(slot -> slot.getOwnerJobID() == jobId)
                            .count());

            JobHistoryService.JobState historyAfterSweep3 =
                    coordinatorService.getJobHistoryService().getJobDetailState(jobId);
            Assertions.assertNotNull(historyAfterSweep3);
            Assertions.assertEquals(
                    historyAfterSweep1.getJobStatus(), historyAfterSweep3.getJobStatus());
            Assertions.assertEquals(
                    historyAfterSweep1.getJobName(), historyAfterSweep3.getJobName());
            Assertions.assertEquals(
                    historyAfterSweep1.getSubmitTime(), historyAfterSweep3.getSubmitTime());
            Assertions.assertEquals(
                    historyAfterSweep1.getStartTime(), historyAfterSweep3.getStartTime());
            Assertions.assertEquals(
                    historyAfterSweep1.getFinishTime(), historyAfterSweep3.getFinishTime());

            // Verify capacity is reusable by a subsequent allocation.
            followUpSlots =
                    originalResourceManager
                            .applyResources(
                                    followUpJobId,
                                    Collections.singletonList(new ResourceProfile()),
                                    Collections.emptyMap())
                            .get(30, TimeUnit.SECONDS);
            Assertions.assertEquals(1, followUpSlots.size());
        } finally {
            ReflectionUtils.setField(
                    coordinatorService, "resourceManager", originalResourceManager);
            if (!followUpSlots.isEmpty()) {
                originalResourceManager.releaseResources(followUpJobId, followUpSlots).join();
            }
            if (ownedSlotProfilesIMap.containsKey(pipelineLocation)) {
                originalResourceManager
                        .releaseResources(jobId, Collections.singletonList(leakedSlot))
                        .join();
                ownedSlotProfilesIMap.remove(pipelineLocation);
            }
            pendingJobCleanupIMap.remove(jobId);
            runningJobInfoIMap.remove(jobId);
            runningJobStateIMap.remove(jobId);
            runningJobStateIMap.remove(pipelineLocation);
            runningJobStateTimestampsIMap.remove(jobId);
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testSecondMasterSwitchSweepRediscoversRetainedTerminalJobAndReleasesSlot()
            throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        ResourceManager originalResourceManager = coordinatorService.getResourceManager();
        List<SlotProfile> allocatedSlots =
                originalResourceManager
                        .applyResources(
                                jobId,
                                Collections.singletonList(new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        SlotProfile leakedSlot = allocatedSlots.get(0);
        ownedSlotProfilesIMap.put(pipelineLocation, slotProfileMap(taskGroupLocation, leakedSlot));

        Data jobData = createJobData(jobId, false, "batch_fake_to_console.conf");
        JobInfo jobInfo = new JobInfo(100L, jobData);
        runningJobInfoIMap.put(jobId, jobInfo);
        runningJobStateIMap.put(jobId, JobStatus.RUNNING);
        runningJobStateIMap.put(pipelineLocation, PipelineStatus.FINISHED);
        runningJobStateTimestampsIMap.put(jobId, new Long[JobStatus.values().length]);

        ResourceManager failingResourceManager = Mockito.spy(originalResourceManager);
        Mockito.doAnswer(
                        invocation -> {
                            CompletableFuture<Void> failed = new CompletableFuture<>();
                            failed.completeExceptionally(
                                    new IllegalStateException("worker temporarily unreachable"));
                            return failed;
                        })
                .when(failingResourceManager)
                .releaseResources(Mockito.eq(jobId), Mockito.anyList());

        try {
            ReflectionUtils.setField(coordinatorService, "resourceManager", failingResourceManager);
            invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);

            JobHistoryService.JobState historyAfterFirstFailover =
                    coordinatorService.getJobHistoryService().getJobDetailState(jobId);
            Assertions.assertNotNull(historyAfterFirstFailover);
            Assertions.assertEquals(JobStatus.FINISHED, historyAfterFirstFailover.getJobStatus());
            Assertions.assertTrue(runningJobInfoIMap.containsKey(jobId));
            Assertions.assertTrue(pendingJobCleanupIMap.containsKey(jobId));
            Assertions.assertTrue(ownedSlotProfilesIMap.containsKey(pipelineLocation));

            // Simulate a second master failover once the worker is reachable again.
            ReflectionUtils.setField(
                    coordinatorService, "resourceManager", originalResourceManager);
            invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);

            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertFalse(
                                        ownedSlotProfilesIMap.containsKey(pipelineLocation));
                                Assertions.assertFalse(runningJobInfoIMap.containsKey(jobId));
                                Assertions.assertFalse(pendingJobCleanupIMap.containsKey(jobId));
                                Assertions.assertEquals(
                                        0,
                                        Arrays.stream(
                                                        server.getSlotService()
                                                                .getWorkerProfile()
                                                                .getAssignedSlots())
                                                .filter(slot -> slot.getOwnerJobID() == jobId)
                                                .count());
                            });

            JobHistoryService.JobState historyAfterSecondFailover =
                    coordinatorService.getJobHistoryService().getJobDetailState(jobId);
            Assertions.assertEquals(
                    historyAfterFirstFailover.getJobStatus(),
                    historyAfterSecondFailover.getJobStatus());
            Assertions.assertEquals(
                    historyAfterFirstFailover.getFinishTime(),
                    historyAfterSecondFailover.getFinishTime());
        } finally {
            ReflectionUtils.setField(
                    coordinatorService, "resourceManager", originalResourceManager);
            if (ownedSlotProfilesIMap.containsKey(pipelineLocation)) {
                originalResourceManager
                        .releaseResources(jobId, Collections.singletonList(leakedSlot))
                        .join();
                ownedSlotProfilesIMap.remove(pipelineLocation);
            }
            pendingJobCleanupIMap.remove(jobId);
            runningJobInfoIMap.remove(jobId);
            runningJobStateIMap.remove(jobId);
            runningJobStateIMap.remove(pipelineLocation);
            runningJobStateTimestampsIMap.remove(jobId);
        }
    }

    @Test
    void testPartialRestoreOrphanFinishedPipelineSlotReleaseRetriedByPendingCleanup()
            throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation finishedPipeline = new PipelineLocation(jobId, 1);
        PipelineLocation runningPipeline = new PipelineLocation(jobId, 2);
        TaskGroupLocation finishedTaskGroup = new TaskGroupLocation(jobId, 1, 1L);
        TaskGroupLocation runningTaskGroup = new TaskGroupLocation(jobId, 2, 2L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);

        ResourceManager originalResourceManager = coordinatorService.getResourceManager();
        List<SlotProfile> allocatedSlots =
                originalResourceManager
                        .applyResources(
                                jobId,
                                Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        SlotProfile finishedSlot = allocatedSlots.get(0);
        SlotProfile runningSlot = allocatedSlots.get(1);
        ownedSlotProfilesIMap.put(
                finishedPipeline, slotProfileMap(finishedTaskGroup, finishedSlot));
        ownedSlotProfilesIMap.put(runningPipeline, slotProfileMap(runningTaskGroup, runningSlot));

        Data jobData =
                createJobData(jobId, false, "stream_two_pipelines_savepoint_partial_failure.conf");
        JobInfo jobInfo = new JobInfo(100L, jobData);
        runningJobInfoIMap.put(jobId, jobInfo);
        runningJobStateIMap.put(jobId, JobStatus.RUNNING);
        runningJobStateIMap.put(finishedPipeline, PipelineStatus.FINISHED);
        runningJobStateIMap.put(runningPipeline, PipelineStatus.RUNNING);

        ResourceManager failingResourceManager = Mockito.spy(originalResourceManager);
        Mockito.doAnswer(
                        invocation -> {
                            CompletableFuture<Void> failed = new CompletableFuture<>();
                            failed.completeExceptionally(
                                    new IllegalStateException("worker temporarily unreachable"));
                            return failed;
                        })
                .when(failingResourceManager)
                .releaseResources(
                        Mockito.eq(jobId), Mockito.eq(Collections.singletonList(finishedSlot)));

        try {
            ReflectionUtils.setField(coordinatorService, "resourceManager", failingResourceManager);
            invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);

            // Initial release of skipped finished pipeline failed -> its slot stays recorded while
            // running pipeline is restored.
            Assertions.assertTrue(ownedSlotProfilesIMap.containsKey(finishedPipeline));
            Assertions.assertTrue(ownedSlotProfilesIMap.containsKey(runningPipeline));

            // Worker recovers -> periodic pipeline cleanup retries and releases only the skipped
            // finished pipeline's slot.
            ReflectionUtils.setField(
                    coordinatorService, "resourceManager", originalResourceManager);
            coordinatorService.runPendingPipelineCleanupOnce();

            Assertions.assertFalse(ownedSlotProfilesIMap.containsKey(finishedPipeline));
            Assertions.assertTrue(ownedSlotProfilesIMap.containsKey(runningPipeline));
            Assertions.assertFalse(
                    Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                            .anyMatch(slot -> slot.equals(finishedSlot)));
            Assertions.assertTrue(
                    Arrays.stream(server.getSlotService().getWorkerProfile().getAssignedSlots())
                            .anyMatch(slot -> slot.equals(runningSlot)));
        } finally {
            ReflectionUtils.setField(
                    coordinatorService, "resourceManager", originalResourceManager);
            coordinatorService.getPendingJobQueue().removeById(jobId);
            JobMaster activeMaster = getRunningJobMasterMap(coordinatorService).remove(jobId);
            if (activeMaster != null) {
                activeMaster.interrupt();
            }
            if (ownedSlotProfilesIMap.containsKey(finishedPipeline)) {
                originalResourceManager
                        .releaseResources(jobId, Collections.singletonList(finishedSlot))
                        .join();
                ownedSlotProfilesIMap.remove(finishedPipeline);
            }
            originalResourceManager
                    .releaseResources(jobId, Collections.singletonList(runningSlot))
                    .join();
            ownedSlotProfilesIMap.remove(runningPipeline);
            runningJobInfoIMap.remove(jobId);
            runningJobStateIMap.remove(jobId);
            runningJobStateIMap.remove(finishedPipeline);
            runningJobStateIMap.remove(runningPipeline);
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testPausedPendingJobCleanupDoesNotReleaseSameIdSavepointRestoreSlots() throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        ResourceManager originalResourceManager = coordinatorService.getResourceManager();
        List<SlotProfile> oldSlots =
                originalResourceManager
                        .applyResources(
                                jobId,
                                Collections.singletonList(new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        SlotProfile oldSlot = oldSlots.get(0);
        ownedSlotProfilesIMap.put(pipelineLocation, slotProfileMap(taskGroupLocation, oldSlot));

        long oldInitTs = 100L;
        Data oldJobData = createJobData(jobId, false, "stream_fake_to_console.conf");
        runningJobInfoIMap.put(jobId, new JobInfo(oldInitTs, oldJobData));
        runningJobStateIMap.put(jobId, JobStatus.SAVEPOINT_DONE);
        runningJobStateTimestampsIMap.put(jobId, new Long[JobStatus.values().length]);
        JobCleanupRecord oldRecord =
                new JobCleanupRecord(
                        oldInitTs,
                        JobStatus.SAVEPOINT_DONE,
                        stateKeys(jobId, pipelineLocation, taskGroupLocation),
                        stateKeys(jobId, pipelineLocation, taskGroupLocation),
                        0L);
        pendingJobCleanupIMap.put(jobId, oldRecord);
        storeCheckpoint(jobId);

        CountDownLatch pausedBetweenValidationAndRelease = new CountDownLatch(1);
        CountDownLatch resumeOldCleanup = new CountDownLatch(1);
        AtomicReference<Throwable> cleanupThreadError = new AtomicReference<>();
        AtomicBoolean recordReleases = new AtomicBoolean(false);
        List<SlotProfile> releasedAfterRestore = new CopyOnWriteArrayList<>();

        ResourceManager spiedResourceManager = Mockito.spy(originalResourceManager);
        Mockito.doAnswer(
                        invocation -> {
                            @SuppressWarnings("unchecked")
                            List<SlotProfile> profiles = invocation.getArgument(1);
                            if (recordReleases.get() && profiles != null) {
                                releasedAfterRestore.addAll(profiles);
                            }
                            return invocation.callRealMethod();
                        })
                .when(spiedResourceManager)
                .releaseResources(Mockito.eq(jobId), Mockito.anyList());

        ReflectionUtils.setField(coordinatorService, "resourceManager", spiedResourceManager);
        coordinatorService.setPendingJobCleanupBeforeReleaseHook(
                (hookJobId, hookRecord) -> {
                    if (hookJobId == jobId && oldRecord.equals(hookRecord)) {
                        pausedBetweenValidationAndRelease.countDown();
                        try {
                            Assertions.assertTrue(
                                    resumeOldCleanup.await(30, TimeUnit.SECONDS),
                                    "timed out waiting to resume old cleanup");
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    }
                });

        Thread oldCleanupThread =
                new Thread(
                        () -> {
                            try {
                                coordinatorService.runPendingJobCleanupOnce();
                            } catch (Throwable t) {
                                cleanupThreadError.set(t);
                            }
                        },
                        "old-cleanup-retry-thread");
        try {
            oldCleanupThread.start();
            Assertions.assertTrue(
                    pausedBetweenValidationAndRelease.await(15, TimeUnit.SECONDS),
                    "old cleanup retry must pause after ownership check and before release");

            // While the old cleanup retry is paused, submit a same-ID savepoint restore and wait
            // until the restored streaming job allocates new live slots.
            coordinatorService
                    .submitJob(
                            jobId, createJobData(jobId, true, "stream_fake_to_console.conf"), true)
                    .join();

            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, coordinatorService.getJobStatus(jobId));
                                Map<TaskGroupLocation, SlotProfile> liveSlots =
                                        ownedSlotProfilesIMap.get(pipelineLocation);
                                Assertions.assertNotNull(liveSlots);
                                Assertions.assertFalse(liveSlots.isEmpty());
                                Assertions.assertTrue(
                                        liveSlots.values().stream()
                                                .noneMatch(slot -> slot.equals(oldSlot)));
                            });

            JobInfo restoredJobInfo = runningJobInfoIMap.get(jobId);
            Assertions.assertNotNull(restoredJobInfo);
            Assertions.assertNotEquals(oldInitTs, restoredJobInfo.getInitializationTimestamp());
            Map<TaskGroupLocation, SlotProfile> restoredLiveSlots =
                    new HashMap<>(ownedSlotProfilesIMap.get(pipelineLocation));
            List<SlotProfile> restoredProfiles = new ArrayList<>(restoredLiveSlots.values());

            // Resume the paused old cleanup retry and verify it does not release or remove the
            // restored job's live allocations.
            recordReleases.set(true);
            resumeOldCleanup.countDown();
            oldCleanupThread.join(15_000L);
            Assertions.assertFalse(oldCleanupThread.isAlive());
            Assertions.assertNull(cleanupThreadError.get());

            for (SlotProfile restoredProfile : restoredProfiles) {
                Assertions.assertFalse(
                        releasedAfterRestore.contains(restoredProfile),
                        "old cleanup retry must not release restored job slot " + restoredProfile);
            }
            Assertions.assertEquals(
                    restoredLiveSlots,
                    ownedSlotProfilesIMap.get(pipelineLocation),
                    "old cleanup retry must not remove restored job's ownedSlotProfilesIMap entry");
            SlotProfile[] assignedSlots =
                    server.getSlotService().getWorkerProfile().getAssignedSlots();
            for (SlotProfile restoredProfile : restoredProfiles) {
                Assertions.assertTrue(
                        Arrays.stream(assignedSlots).anyMatch(restoredProfile::equals),
                        "restored job slot must remain assigned on worker: " + restoredProfile);
            }
            Assertions.assertEquals(
                    restoredJobInfo.getInitializationTimestamp(),
                    runningJobInfoIMap.get(jobId).getInitializationTimestamp());
            Assertions.assertEquals(JobStatus.RUNNING, coordinatorService.getJobStatus(jobId));
        } finally {
            resumeOldCleanup.countDown();
            coordinatorService.setPendingJobCleanupBeforeReleaseHook(null);
            oldCleanupThread.join(5_000L);
            ReflectionUtils.setField(
                    coordinatorService, "resourceManager", originalResourceManager);
            if (coordinatorService.getJobMaster(jobId) != null) {
                coordinatorService.cancelJob(jobId).join();
                await().atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                JobStatus.CANCELED,
                                                coordinatorService.getJobStatus(jobId)));
            }
            pendingJobCleanupIMap.remove(jobId);
            ownedSlotProfilesIMap.remove(pipelineLocation);
            runningJobInfoIMap.remove(jobId);
            runningJobStateIMap.remove(jobId);
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testConcurrentSameIdSavepointRestoreWaitsForInFlightCleanupSlotRelease() throws Exception {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        TaskGroupLocation taskGroupLocation = new TaskGroupLocation(jobId, 1, 1L);

        IMap<Long, JobInfo> runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);

        ResourceManager originalResourceManager = coordinatorService.getResourceManager();
        List<SlotProfile> oldSlots =
                originalResourceManager
                        .applyResources(
                                jobId,
                                Collections.singletonList(new ResourceProfile()),
                                Collections.emptyMap())
                        .get(30, TimeUnit.SECONDS);
        SlotProfile oldSlot = oldSlots.get(0);
        ownedSlotProfilesIMap.put(pipelineLocation, slotProfileMap(taskGroupLocation, oldSlot));

        long oldInitTs = 100L;
        Data oldJobData = createJobData(jobId, false, "stream_fake_to_console.conf");
        runningJobInfoIMap.put(jobId, new JobInfo(oldInitTs, oldJobData));
        runningJobStateIMap.put(jobId, JobStatus.SAVEPOINT_DONE);
        runningJobStateTimestampsIMap.put(jobId, new Long[JobStatus.values().length]);
        JobCleanupRecord oldRecord =
                new JobCleanupRecord(
                        oldInitTs,
                        JobStatus.SAVEPOINT_DONE,
                        stateKeys(jobId, pipelineLocation, taskGroupLocation),
                        stateKeys(jobId, pipelineLocation, taskGroupLocation),
                        0L);
        pendingJobCleanupIMap.put(jobId, oldRecord);
        storeCheckpoint(jobId);

        CountDownLatch oldReleaseInFlight = new CountDownLatch(1);
        CountDownLatch allowOldReleaseComplete = new CountDownLatch(1);
        AtomicInteger oldSlotReleaseCount = new AtomicInteger();
        AtomicReference<Throwable> cleanupThreadError = new AtomicReference<>();

        ResourceManager spiedResourceManager = Mockito.spy(originalResourceManager);
        Mockito.doAnswer(
                        invocation -> {
                            @SuppressWarnings("unchecked")
                            List<SlotProfile> profiles = invocation.getArgument(1);
                            if (profiles != null && profiles.contains(oldSlot)) {
                                if (oldSlotReleaseCount.incrementAndGet() == 1) {
                                    oldReleaseInFlight.countDown();
                                    Assertions.assertTrue(
                                            allowOldReleaseComplete.await(30, TimeUnit.SECONDS),
                                            "timed out waiting to finish in-flight release");
                                }
                            }
                            return invocation.callRealMethod();
                        })
                .when(spiedResourceManager)
                .releaseResources(Mockito.eq(jobId), Mockito.anyList());

        ReflectionUtils.setField(coordinatorService, "resourceManager", spiedResourceManager);
        Thread oldCleanupThread =
                new Thread(
                        () -> {
                            try {
                                coordinatorService.runPendingJobCleanupOnce();
                            } catch (Throwable t) {
                                cleanupThreadError.set(t);
                            }
                        },
                        "in-flight-cleanup-thread");
        try {
            oldCleanupThread.start();
            Assertions.assertTrue(
                    oldReleaseInFlight.await(15, TimeUnit.SECONDS),
                    "old cleanup must enter in-flight slot release");

            // Start same-ID savepoint restore while old cleanup holds the per-job fence.
            CompletableFuture<Void> restoreSubmitFuture =
                    coordinatorService.submitJob(
                            jobId, createJobData(jobId, true, "stream_fake_to_console.conf"), true);

            // Restore submission must wait behind the fence instead of overwriting runningJobInfo.
            Thread.sleep(300L);
            Assertions.assertFalse(restoreSubmitFuture.isDone());
            Assertions.assertEquals(
                    oldInitTs, runningJobInfoIMap.get(jobId).getInitializationTimestamp());

            // Let old cleanup finish; restore should then proceed cleanly and keep its new slots.
            allowOldReleaseComplete.countDown();
            oldCleanupThread.join(15_000L);
            Assertions.assertFalse(oldCleanupThread.isAlive());
            Assertions.assertNull(cleanupThreadError.get());
            restoreSubmitFuture.get(30, TimeUnit.SECONDS);

            Assertions.assertEquals(1, oldSlotReleaseCount.get());
            Assertions.assertFalse(pendingJobCleanupIMap.containsKey(jobId));
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, coordinatorService.getJobStatus(jobId));
                                Map<TaskGroupLocation, SlotProfile> liveSlots =
                                        ownedSlotProfilesIMap.get(pipelineLocation);
                                Assertions.assertNotNull(liveSlots);
                                Assertions.assertFalse(liveSlots.isEmpty());
                                Assertions.assertTrue(
                                        liveSlots.values().stream()
                                                .noneMatch(slot -> slot.equals(oldSlot)));
                            });
        } finally {
            allowOldReleaseComplete.countDown();
            oldCleanupThread.join(5_000L);
            ReflectionUtils.setField(
                    coordinatorService, "resourceManager", originalResourceManager);
            if (coordinatorService.getJobMaster(jobId) != null) {
                coordinatorService.cancelJob(jobId).join();
                await().atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                JobStatus.CANCELED,
                                                coordinatorService.getJobStatus(jobId)));
            }
            pendingJobCleanupIMap.remove(jobId);
            ownedSlotProfilesIMap.remove(pipelineLocation);
            runningJobInfoIMap.remove(jobId);
            runningJobStateIMap.remove(jobId);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<Long, JobMaster> getRunningJobMasterMap(CoordinatorService coordinatorService)
            throws Exception {
        Field field = CoordinatorService.class.getDeclaredField("runningJobMasterMap");
        field.setAccessible(true);
        return (Map<Long, JobMaster>) field.get(coordinatorService);
    }

    private Set<Object> stateKeys(Object... keys) {
        Set<Object> stateKeys = new LinkedHashSet<>();
        for (Object key : keys) {
            stateKeys.add(key);
        }
        return stateKeys;
    }

    private Map<TaskGroupLocation, SlotProfile> slotProfileMap(
            TaskGroupLocation location, SlotProfile slotProfile) {
        Map<TaskGroupLocation, SlotProfile> map = new HashMap<>();
        map.put(location, slotProfile);
        return map;
    }

    private void invokeRestoreJobFromMasterActiveSwitch(
            CoordinatorService coordinatorService, long jobId, JobInfo jobInfo) throws Exception {
        Method method =
                CoordinatorService.class.getDeclaredMethod(
                        "restoreJobFromMasterActiveSwitch", Long.class, JobInfo.class);
        method.setAccessible(true);
        method.invoke(coordinatorService, jobId, jobInfo);
    }

    private Data createJobData(long jobId, boolean isStartWithSavePoint) {
        return createJobData(jobId, isStartWithSavePoint, "batch_fake_to_console.conf");
    }

    private Data createJobData(long jobId, boolean isStartWithSavePoint, String configFile) {
        return createJobData(jobId, isStartWithSavePoint, configFile, Collections.emptyMap());
    }

    private Data createJobData(
            long jobId,
            boolean isStartWithSavePoint,
            String configFile,
            Map<String, Object> envOptions) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(configFile, "job-cleanup-submit-test", jobId);
        logicalDag.getJobConfig().getEnvOptions().putAll(envOptions);
        JobImmutableInformation jobImmutableInformation =
                new JobImmutableInformation(
                        jobId,
                        "Test",
                        isStartWithSavePoint,
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        return nodeEngine.getSerializationService().toData(jobImmutableInformation);
    }

    private void storeCheckpoint(long jobId) throws CheckpointStorageException {
        long now = System.currentTimeMillis();
        CompletedCheckpoint completedCheckpoint =
                new CompletedCheckpoint(
                        jobId,
                        1,
                        1,
                        now,
                        CheckpointType.COMPLETED_POINT_TYPE,
                        now,
                        new HashMap<>(),
                        new HashMap<>());
        server.getCheckpointService()
                .getCheckpointStorage()
                .storeCheckPoint(
                        PipelineState.builder()
                                .jobId(String.valueOf(jobId))
                                .pipelineId(1)
                                .checkpointId(1)
                                .states(new ProtoStuffSerializer().serialize(completedCheckpoint))
                                .build());
    }
}
