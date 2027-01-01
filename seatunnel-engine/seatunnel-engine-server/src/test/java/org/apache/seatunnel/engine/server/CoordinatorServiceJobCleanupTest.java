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
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.PendingSourceState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.operation.SubmitJobOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.engine.server.utils.PeekBlockingQueue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.mockito.Mockito;

import com.hazelcast.internal.nio.BufferObjectDataOutput;
import com.hazelcast.internal.nio.IOUtil;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.exception.RetryableHazelcastException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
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
    void lateCleanupCannotRetireANewRunStartedInTheSameMillisecond() {
        long jobId = System.currentTimeMillis();
        JobInfo first = JobInfo.newRun(100L, null);
        JobInfo next = JobInfo.newRun(100L, null);
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Long, JobCleanupRecord> cleanup =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);
        try {
            registrations.put(jobId, next);
            state.put(jobId, JobStatus.FINISHED);
            Assertions.assertNotEquals(first.identity(), next.identity());
            Assertions.assertEquals(next.identity(), registrations.get(jobId).identity());
            for (JobRunIdentity stale :
                    List.of(first.identity(), new JobInfo(100L, null).identity())) {
                cleanup.put(
                        jobId,
                        new JobCleanupRecord(
                                stale,
                                JobStatus.FINISHED,
                                Set.of(jobId),
                                Collections.emptySet(),
                                0));
                server.getCoordinatorService().runPendingJobCleanupOnce();
                Assertions.assertEquals(next.identity(), registrations.get(jobId).identity());
                Assertions.assertEquals(JobStatus.FINISHED, state.get(jobId));
                Assertions.assertFalse(cleanup.containsKey(jobId));
            }
            cleanup.put(
                    jobId,
                    new JobCleanupRecord(
                            next.identity(),
                            JobStatus.FINISHED,
                            Set.of(jobId),
                            Collections.emptySet(),
                            0));
            server.getCoordinatorService().runPendingJobCleanupOnce();
            Assertions.assertFalse(cleanup.containsKey(jobId));
            Assertions.assertFalse(registrations.containsKey(jobId));
            Assertions.assertFalse(state.containsKey(jobId));
        } finally {
            registrations.remove(jobId);
            state.remove(jobId);
            cleanup.remove(jobId);
        }
    }

    @Test
    void historicalOwnerRoundTripsWithoutChangingTheConditionalUpdateBytes() throws Exception {
        byte[] legacy = ByteBuffer.allocate(Long.BYTES).putLong(100L).array();
        JobRunIdentity owner =
                JobRunIdentity.read(new DataInputStream(new ByteArrayInputStream(legacy)));
        Assertions.assertNull(owner.getRunId());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        owner.write(new DataOutputStream(bytes));
        Assertions.assertArrayEquals(legacy, bytes.toByteArray());
        byte[] unknown = ByteBuffer.allocate(Long.BYTES).putLong(-2L).array();
        Assertions.assertThrows(
                IOException.class,
                () -> JobRunIdentity.read(new DataInputStream(new ByteArrayInputStream(unknown))));
        byte[] truncated = ByteBuffer.allocate(Long.BYTES).putLong(-1L).array();
        Assertions.assertThrows(
                EOFException.class,
                () ->
                        JobRunIdentity.read(
                                new DataInputStream(new ByteArrayInputStream(truncated))));
    }

    @Test
    void originalJobAndCleanupBytesRemainValidForConditionalRemoval() throws Exception {
        InternalSerializationService service =
                (InternalSerializationService) nodeEngine.getSerializationService();
        long id = System.currentTimeMillis();
        Data data = createJobData(id, false);
        BufferObjectDataOutput oldJob = service.createObjectDataOutput();
        oldJob.writeLong(100L);
        IOUtil.writeData(oldJob, data);
        JobInfo job = new JobInfo();
        job.readData(service.createObjectDataInput(oldJob.toByteArray()));
        Assertions.assertNull(job.getRunId());
        Assertions.assertEquals(data, job.getJobImmutableInformation());
        BufferObjectDataOutput encodedJob = service.createObjectDataOutput();
        job.writeData(encodedJob);
        Assertions.assertArrayEquals(oldJob.toByteArray(), encodedJob.toByteArray());

        PipelineLocation pipeline = new PipelineLocation(id, 1);
        BufferObjectDataOutput oldCleanup = service.createObjectDataOutput();
        oldCleanup.writeLong(100L);
        oldCleanup.writeString(JobStatus.FINISHED.name());
        oldCleanup.writeInt(2);
        oldCleanup.writeObject(pipeline);
        oldCleanup.writeObject(id);
        oldCleanup.writeInt(1);
        oldCleanup.writeObject(id);
        oldCleanup.writeLong(42L);
        JobCleanupRecord cleanup = new JobCleanupRecord();
        cleanup.readData(service.createObjectDataInput(oldCleanup.toByteArray()));
        Assertions.assertEquals(job.identity(), cleanup.getOwner());
        BufferObjectDataOutput encodedCleanup = service.createObjectDataOutput();
        cleanup.writeData(encodedCleanup);
        Assertions.assertArrayEquals(oldCleanup.toByteArray(), encodedCleanup.toByteArray());
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Long, JobCleanupRecord> pending =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);
        try {
            registrations.put(id, job);
            pending.put(id, cleanup);
            Assertions.assertTrue(pending.remove(id, pending.get(id)));
            Assertions.assertTrue(registrations.remove(id, registrations.get(id)));
        } finally {
            pending.remove(id);
            registrations.remove(id);
        }
    }

    @Test
    void duplicateSubmissionWaitsForTheOnlyRegistration() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        Data data = createJobData(id, false, "stream_fake_to_console.conf");
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Long, JobInfo> gated = Mockito.spy(registrations);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Mockito.doAnswer(
                        call -> {
                            entered.countDown();
                            Assertions.assertTrue(resume.await(10, TimeUnit.SECONDS));
                            return call.callRealMethod();
                        })
                .when(gated)
                .putIfAbsent(Mockito.eq(id), Mockito.any(JobInfo.class));
        ReflectionUtils.setField(coordinator, "runningJobInfoIMap", gated);
        try {
            java.util.concurrent.Future<Void> first = coordinator.submitJob(id, data, false);
            Assertions.assertTrue(entered.await(10, TimeUnit.SECONDS));
            java.util.concurrent.Future<Void> second = coordinator.submitJob(id, data, false);
            Assertions.assertFalse(second.isDone());
            resume.countDown();
            first.get(15, TimeUnit.SECONDS);
            second.get(15, TimeUnit.SECONDS);
            Mockito.verify(gated).putIfAbsent(Mockito.eq(id), Mockito.any(JobInfo.class));
            Assertions.assertNotNull(registrations.get(id).getRunId());
        } finally {
            resume.countDown();
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", registrations);
            coordinator.cancelJob(id).get(15, TimeUnit.SECONDS);
        }
    }

    @Test
    void delayedReservationAfterTakeoverScanCannotBlockResubmission() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        Data data = createJobData(id, false, "stream_fake_to_console.conf");
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        JobInfo formerRun = JobInfo.newRun(100L, data);
        JobInfo delayed = formerRun.reserveFor(UUID.randomUUID());
        Assertions.assertFalse(registrations.containsKey(id));
        // An old member's request reaches the partition after the recovery scan.
        Assertions.assertNull(registrations.putIfAbsent(id, delayed));
        try {
            coordinator.submitJob(id, data, false).get(15, TimeUnit.SECONDS);
            JobInfo active = registrations.get(id);
            Assertions.assertNull(active.getReservingMaster());
            Assertions.assertNotEquals(formerRun.identity(), active.identity());
            JobMaster owner = coordinator.getJobMaster(id);
            Assertions.assertNotNull(owner);
            coordinator.restoreJobFromMasterActiveSwitch(id, delayed);
            Assertions.assertSame(owner, coordinator.getJobMaster(id));
            Assertions.assertFalse(registrations.replace(id, delayed, formerRun));
            Assertions.assertEquals(active.identity(), registrations.get(id).identity());
        } finally {
            coordinator.cancelJob(id).get(15, TimeUnit.SECONDS);
            registrations.remove(id, delayed);
        }
    }

    @Test
    void lostReservationAndPublicationRepliesAreResolvedByReadingBackTheSameRun() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        Data data = createJobData(id, false, "stream_fake_to_console.conf");
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Long, JobInfo> lost = Mockito.spy(registrations);
        org.mockito.stubbing.Answer<Object> loseReply =
                call -> {
                    call.callRealMethod();
                    throw new RetryableHazelcastException("reply lost");
                };
        Mockito.doAnswer(loseReply)
                .when(lost)
                .putIfAbsent(Mockito.eq(id), Mockito.any(JobInfo.class));
        Mockito.doAnswer(loseReply)
                .when(lost)
                .replace(Mockito.eq(id), Mockito.any(JobInfo.class), Mockito.any(JobInfo.class));
        ReflectionUtils.setField(coordinator, "runningJobInfoIMap", lost);
        try {
            coordinator.submitJob(id, data, false).get(15, TimeUnit.SECONDS);
            Assertions.assertNull(registrations.get(id).getReservingMaster());
            Mockito.verify(lost).putIfAbsent(Mockito.eq(id), Mockito.any(JobInfo.class));
            Mockito.verify(lost)
                    .replace(
                            Mockito.eq(id), Mockito.any(JobInfo.class), Mockito.any(JobInfo.class));
        } finally {
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", registrations);
            coordinator.cancelJob(id).get(15, TimeUnit.SECONDS);
        }
    }

    @Test
    void transientOwnershipReadDoesNotSkipTakeover() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        JobInfo run = JobInfo.newRun(100L, createJobData(id, false));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Long, JobInfo> flaky = Mockito.spy(registrations);
        doThrow(new RetryableHazelcastException("partition moving"))
                .doCallRealMethod()
                .when(flaky)
                .getEntryView(id);
        try {
            registrations.put(id, run);
            state.put(id, JobStatus.FINISHED);
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", flaky);
            coordinator.restoreJobFromMasterActiveSwitch(id, run);
            Assertions.assertFalse(registrations.containsKey(id));
            Assertions.assertEquals(JobStatus.FINISHED, coordinator.getJobStatus(id));
        } finally {
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", registrations);
            registrations.remove(id, run);
            state.remove(id);
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void delayedTerminalCleanupCannotDeleteReplacementCheckpointOrRecord() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        JobInfo first =
                JobInfo.newRun(100L, createJobData(id, false, "stream_fake_to_console.conf"));
        JobInfo next = JobInfo.newRun(100L, first.getJobImmutableInformation());
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Long, JobCleanupRecord> pending =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        JobCleanupRecord record =
                new JobCleanupRecord(
                        next.identity(),
                        JobStatus.FINISHED,
                        Collections.singleton(id),
                        Collections.emptySet(),
                        System.currentTimeMillis());
        try {
            registrations.put(id, next);
            state.put(id, JobStatus.FINISHED);
            storeCheckpoint(id);
            UUID owner = activation(coordinator);
            coordinator.cleanupTerminalZombieJob(owner, id, first, JobStatus.FINISHED);
            pending.put(id, record);
            coordinator.cleanupTerminalZombieJob(owner, id, first, JobStatus.FINISHED);
            Assertions.assertEquals(record, pending.get(id));
            Assertions.assertEquals(next, registrations.get(id));
            Assertions.assertNull(coordinator.getJobHistoryService().getJobDetailState(id));
            Assertions.assertFalse(
                    server.getCheckpointService()
                            .getCheckpointStorage()
                            .getAllCheckpoints(String.valueOf(id))
                            .isEmpty());
            Assertions.assertTrue(pending.remove(id, record));
            coordinator.cleanupTerminalZombieJob(owner, id, next, JobStatus.FINISHED);
            Assertions.assertTrue(
                    server.getCheckpointService()
                            .getCheckpointStorage()
                            .getAllCheckpoints(String.valueOf(id))
                            .isEmpty());
        } finally {
            pending.remove(id, record);
            state.remove(id);
            registrations.remove(id, next);
            server.getCheckpointService()
                    .getCheckpointStorage()
                    .deleteCheckpoint(String.valueOf(id));
        }
    }

    @Test
    void cancellationAfterRestoreInsertionDrivesTheRealPlanToCompletion() throws Exception {
        assertRestoreCancellation(false, false);
    }

    @Test
    void cancellationDuringHandoffCannotSkipRestoredPipelines() throws Exception {
        assertRestoreCancellation(true, false);
    }

    @Test
    void forceStopDuringHandoffCannotSkipRestoredPipelines() throws Exception {
        assertRestoreCancellation(true, true);
    }

    @Test
    void forceStopAfterRestoreInsertionDrivesTheRealPlanToCompletion() throws Exception {
        assertRestoreCancellation(false, true);
    }

    @Test
    void takeoverWithdrawsAnUnsentSavepointBeforeScheduling() throws Exception {
        var coordinator = server.getCoordinatorService();
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> states =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        var original = coordinator.getPendingJobQueue();
        PeekBlockingQueue<PendingJobInfo> queue = new PeekBlockingQueue<>(PendingJobInfo::getJobId);
        try {
            ReflectionUtils.setField(coordinator, "pendingJobQueue", queue);
            long id =
                    nodeEngine.getHazelcastInstance().getFlakeIdGenerator("takeover-phase").newId();
            JobInfo run =
                    JobInfo.newRun(100L, createJobData(id, false, "stream_fake_to_console.conf"));
            registrations.put(id, run);
            states.put(id, JobStatus.RUNNING);
            try {
                coordinator.restoreJobFromMasterActiveSwitch(id, run);
                var entry = queue.getById(id);
                Assertions.assertTrue(entry.isPublished());
                Assertions.assertEquals(JobStatus.RUNNING, states.get(id));
                entry.getJobMaster().getPhysicalPlan().savepointJob();
                Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, states.get(id));
                entry.getJobMaster().interrupt();
                queue.remove(entry);

                coordinator.restoreJobFromMasterActiveSwitch(id, run);
                Assertions.assertTrue(queue.getById(id).isPublished());
                Assertions.assertEquals(JobStatus.RUNNING, states.get(id));
            } finally {
                var entry = queue.getById(id);
                if (entry != null) {
                    entry.getJobMaster().interrupt();
                    queue.remove(entry);
                }
                registrations.remove(id, run);
                states.remove(id);
            }
        } finally {
            ReflectionUtils.setField(coordinator, "pendingJobQueue", original);
        }
    }

    @Test
    void rejectingARestoredJobDrainsItsPipelinesBeforeReportingFailure() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        JobInfo run = JobInfo.newRun(100L, createJobData(id, false, "stream_fake_to_console.conf"));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> states =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        PeekBlockingQueue<PendingJobInfo> original = coordinator.getPendingJobQueue();
        PeekBlockingQueue<PendingJobInfo> queue = new PeekBlockingQueue<>(PendingJobInfo::getJobId);
        try {
            registrations.put(id, run);
            states.put(id, JobStatus.RUNNING);
            // The scheduler waits on the original queue. Drive its REJECT decision explicitly.
            ReflectionUtils.setField(coordinator, "pendingJobQueue", queue);
            coordinator.restoreJobFromMasterActiveSwitch(id, run);
            PendingJobInfo entry = queue.getById(id);
            JobMaster master = entry.getJobMaster();
            var waiter = coordinator.waitForJobComplete(id);
            IMap<Object, Object> lost = Mockito.spy(states);
            Mockito.doAnswer(
                            call -> {
                                call.callRealMethod();
                                Mockito.doThrow(
                                                new RetryableHazelcastException(
                                                        "first read also lost"))
                                        .doCallRealMethod()
                                        .when(lost)
                                        .get(id);
                                throw new RetryableHazelcastException("REJECT reply lost");
                            })
                    .when(lost)
                    .replace(id, JobStatus.RUNNING, JobStatus.FAILING);
            ReflectionUtils.setField(master.getPhysicalPlan(), "runningJobStateIMap", lost);
            coordinator.rejectPending(entry);
            Assertions.assertEquals(JobStatus.FAILED, waiter.get(15, TimeUnit.SECONDS).getStatus());
            Assertions.assertTrue(
                    master.getPhysicalPlan().getPipelineList().stream()
                            .allMatch(pipeline -> pipeline.getCurrPipelineStatus().isEndState()));
            Assertions.assertFalse(queue.contains(id));
        } finally {
            ReflectionUtils.setField(coordinator, "pendingJobQueue", original);
            registrations.remove(id, run);
            states.remove(id);
        }
    }

    @Test
    void schedulerHonorsCancellationAfterLosingEveryImmediateReply() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        JobInfo run = JobInfo.newRun(100L, createJobData(id, false, "stream_fake_to_console.conf"));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> states =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        PeekBlockingQueue<PendingJobInfo> original = coordinator.getPendingJobQueue();
        PeekBlockingQueue<PendingJobInfo> queue = new PeekBlockingQueue<>(PendingJobInfo::getJobId);
        try {
            registrations.put(id, run);
            states.put(id, JobStatus.RUNNING);
            ReflectionUtils.setField(coordinator, "pendingJobQueue", queue);
            coordinator.restoreJobFromMasterActiveSwitch(id, run);
            PendingJobInfo entry = queue.getById(id);
            PhysicalPlan plan = entry.getJobMaster().getPhysicalPlan();
            var waiter = coordinator.waitForJobComplete(id);
            IMap<Object, Object> unavailable = Mockito.spy(states);
            Mockito.doAnswer(
                            call -> {
                                call.callRealMethod();
                                Mockito.doThrow(
                                                new RetryableHazelcastException(
                                                        "partition unavailable"))
                                        .when(unavailable)
                                        .get(id);
                                throw new RetryableHazelcastException("cancel reply lost");
                            })
                    .when(unavailable)
                    .replace(id, JobStatus.RUNNING, JobStatus.CANCELING);
            ReflectionUtils.setField(plan, "runningJobStateIMap", unavailable);
            Assertions.assertThrows(
                    CompletionException.class, () -> coordinator.cancelJob(id).join());
            Assertions.assertEquals(JobStatus.CANCELING, states.get(id));
            ReflectionUtils.setField(plan, "runningJobStateIMap", states);
            coordinator.rejectPending(entry);
            Assertions.assertEquals(
                    JobStatus.CANCELED, waiter.get(15, TimeUnit.SECONDS).getStatus());
            Assertions.assertNull(queue.getById(id));
        } finally {
            ReflectionUtils.setField(coordinator, "pendingJobQueue", original);
            registrations.remove(id, run);
            states.remove(id);
        }
    }

    @Test
    void forceStopUpgradesQueuedTerminationWithoutErasingFailure() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        JobInfo run = JobInfo.newRun(100L, createJobData(id, false, "stream_fake_to_console.conf"));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> states =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        PeekBlockingQueue<PendingJobInfo> original = coordinator.getPendingJobQueue();
        PeekBlockingQueue<PendingJobInfo> queue = new PeekBlockingQueue<>(PendingJobInfo::getJobId);
        try {
            registrations.put(id, run);
            states.put(id, JobStatus.RUNNING);
            ReflectionUtils.setField(coordinator, "pendingJobQueue", queue);
            coordinator.restoreJobFromMasterActiveSwitch(id, run);
            PendingJobInfo entry = queue.getById(id);
            PhysicalPlan plan = entry.getJobMaster().getPhysicalPlan();
            plan.rejectBeforeStart(new IllegalStateException("no resources"));
            // Pause while the executor is saturated and termination is waiting to be dispatched.
            entry.beginCompletion();
            coordinator.stopJob(id).get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    true, ReflectionUtils.getField(plan, "forceStopOnStart").orElseThrow());
            Assertions.assertEquals(JobStatus.FAILING, plan.getJobStatus());
            Assertions.assertSame(entry, queue.getById(id));
            IMap<Object, Object> unavailable = Mockito.spy(states);
            Mockito.doThrow(new RetryableHazelcastException("first startup read lost"))
                    .doThrow(new RetryableHazelcastException("second startup read lost"))
                    .doCallRealMethod()
                    .when(unavailable)
                    .get(id);
            ReflectionUtils.setField(plan, "runningJobStateIMap", unavailable);
            java.util.concurrent.CompletableFuture<Void> runner =
                    java.util.concurrent.CompletableFuture.runAsync(entry.getJobMaster()::run);
            var result =
                    entry.getJobMaster().getJobMasterCompleteFuture().get(15, TimeUnit.SECONDS);
            Assertions.assertEquals(JobStatus.FAILED, result.getStatus());
            Assertions.assertTrue(result.getError().contains("no resources"));
            runner.get(15, TimeUnit.SECONDS);
        } finally {
            ReflectionUtils.setField(coordinator, "pendingJobQueue", original);
            registrations.remove(id, run);
            states.remove(id);
        }
    }

    @SuppressWarnings("unchecked")
    private void assertRestoreCancellation(boolean handoff, boolean force) throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        JobInfo run = JobInfo.newRun(100L, createJobData(id, false, "stream_fake_to_console.conf"));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        PeekBlockingQueue<PendingJobInfo> original = coordinator.getPendingJobQueue();
        PeekBlockingQueue<PendingJobInfo> queue =
                Mockito.spy(new PeekBlockingQueue<>(PendingJobInfo::getJobId));
        Map<Long, JobMaster> running =
                (Map<Long, JobMaster>)
                        ReflectionUtils.getField(coordinator, "runningJobMasterMap").orElseThrow();
        AtomicReference<JobMaster> restored = new AtomicReference<>();
        Mockito.doAnswer(
                        call -> {
                            call.callRealMethod();
                            PendingJobInfo entry = queue.getById(id);
                            Assertions.assertFalse(entry.isPublished());
                            restored.set(entry.getJobMaster());
                            // Pause after the scheduler transferred ownership but before run().
                            if (handoff) {
                                state.set(id, JobStatus.PENDING);
                                running.put(id, restored.get());
                                queue.remove(entry);
                            }
                            (force ? coordinator.stopJob(id) : coordinator.cancelJob(id))
                                    .get(10, TimeUnit.SECONDS);
                            if (handoff) {
                                Assertions.assertEquals(JobStatus.CANCELING, state.get(id));
                                Assertions.assertFalse(
                                        restored.get().getJobMasterCompleteFuture().isDone());
                                restored.get().getPhysicalPlan().startJob();
                            }
                            return null;
                        })
                .when(queue)
                .put(Mockito.any());
        try {
            registrations.put(id, run);
            state.put(id, JobStatus.RUNNING);
            ReflectionUtils.setField(coordinator, "pendingJobQueue", queue);
            coordinator.restoreJobFromMasterActiveSwitch(id, run);
            JobMaster master = restored.get();
            Assertions.assertNotNull(master);
            master.getJobMasterCompleteFuture().get(10, TimeUnit.SECONDS);
            if (handoff) {
                running.remove(id, master);
            }
            Assertions.assertEquals(JobStatus.CANCELED, coordinator.getJobStatus(id));
            Assertions.assertFalse(queue.contains(id));
            Assertions.assertFalse(
                    nodeEngine
                            .getHazelcastInstance()
                            .getMap(Constant.IMAP_OWNED_SLOT_PROFILES)
                            .containsKey(new PipelineLocation(id, 1)));
        } finally {
            running.remove(id);
            ReflectionUtils.setField(coordinator, "pendingJobQueue", original);
            registrations.remove(id, run);
            state.remove(id);
        }
    }

    @Test
    void stagedSubmissionWithDurableCancellationCompletesExistingWaiters() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        IMap<Object, Object> states =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        PeekBlockingQueue<PendingJobInfo> original = coordinator.getPendingJobQueue();
        PeekBlockingQueue<PendingJobInfo> queue =
                Mockito.spy(new PeekBlockingQueue<>(PendingJobInfo::getJobId));
        AtomicReference<
                        java.util.concurrent.Future<
                                org.apache.seatunnel.engine.common.job.JobResult>>
                waiting = new AtomicReference<>();
        Mockito.doAnswer(
                        call -> {
                            call.callRealMethod();
                            PendingJobInfo entry = queue.getById(id);
                            Assertions.assertFalse(entry.isPublished());
                            waiting.set(coordinator.waitForJobComplete(id));
                            // Cancel has persisted its decision but lost all replies before
                            // beginCompletion.
                            states.set(id, JobStatus.CANCELED);
                            return null;
                        })
                .when(queue)
                .put(Mockito.any());
        try {
            ReflectionUtils.setField(coordinator, "pendingJobQueue", queue);
            coordinator
                    .submitJob(id, createJobData(id, false, "stream_fake_to_console.conf"), false)
                    .get(15, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    JobStatus.CANCELED, waiting.get().get(8, TimeUnit.SECONDS).getStatus());
            await().atMost(10, TimeUnit.SECONDS).until(() -> queue.getById(id) == null);
            Assertions.assertEquals(
                    JobStatus.CANCELED, coordinator.waitForJobComplete(id).join().getStatus());
        } finally {
            ReflectionUtils.setField(coordinator, "pendingJobQueue", original);
            states.remove(id);
            nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO).remove(id);
        }
    }

    @Test
    void lostPendingReadbackKeepsThePublishedRunSchedulable() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Object> flaky = Mockito.spy(state);
        AtomicInteger reads = new AtomicInteger();
        Mockito.doAnswer(
                        call -> {
                            Object value = call.callRealMethod();
                            if (value == JobStatus.PENDING && reads.incrementAndGet() <= 2) {
                                throw new RetryableHazelcastException("PENDING read reply lost");
                            }
                            return value;
                        })
                .when(flaky)
                .get(id);
        try {
            ReflectionUtils.setField(coordinator, "runningJobStateIMap", flaky);
            coordinator
                    .submitJob(id, createJobData(id, false, "stream_fake_to_console.conf"), false)
                    .get(15, TimeUnit.SECONDS);
            Assertions.assertTrue(reads.get() > 2);
            Assertions.assertNotNull(registrations.get(id).getRunId());
            Assertions.assertNotNull(coordinator.getJobMaster(id));
        } finally {
            ReflectionUtils.setField(coordinator, "runningJobStateIMap", state);
            coordinator.cancelJob(id).get(15, TimeUnit.SECONDS);
        }
    }

    @Test
    void failedSavepointInitializationReleasesTheJobIdForRetry() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        Data data = createJobData(id, true, "stream_fake_to_console.conf");
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> states =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Long[]> timestamps =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        IMap<Object, Object> flaky = Mockito.spy(states);
        // PhysicalPlan has written the pipeline state and job timestamps, but not CREATED.
        doThrow(new RetryableHazelcastException("job status unavailable"))
                .doCallRealMethod()
                .when(flaky)
                .get(id);
        try {
            ReflectionUtils.setField(coordinator, "runningJobStateIMap", flaky);
            CompletionException failure =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () -> coordinator.submitJob(id, data, true).join());
            Assertions.assertTrue(
                    failure.getCause().getMessage().contains("job status unavailable"));
            Assertions.assertEquals(JobStatus.FAILED, coordinator.getJobStatus(id));
            Assertions.assertFalse(registrations.containsKey(id));
            Assertions.assertFalse(states.containsKey(new PipelineLocation(id, 1)));
            Assertions.assertFalse(timestamps.containsKey(id));

            coordinator.submitJob(id, data, true).get(15, TimeUnit.SECONDS);
            Assertions.assertNotNull(coordinator.getJobMaster(id));
        } finally {
            ReflectionUtils.setField(coordinator, "runningJobStateIMap", states);
            coordinator.cancelJob(id).get(15, TimeUnit.SECONDS);
        }
    }

    @Test
    void failedFreshSubmissionInitReleasesJobIdForResubmission() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        Data data = createJobData(id, false, "stream_fake_to_console.conf");
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> states =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Object> flaky = Mockito.spy(states);
        // Simulate an init failure (for example SaveMode target unavailable) before CREATED is
        // written to runningJobStateIMap.
        doThrow(new RuntimeException("save mode target unreachable"))
                .doCallRealMethod()
                .when(flaky)
                .get(id);
        try {
            ReflectionUtils.setField(coordinator, "runningJobStateIMap", flaky);
            CompletionException failure =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () -> coordinator.submitJob(id, data, false).join());
            Assertions.assertTrue(
                    failure.getCause().getMessage().contains("save mode target unreachable"));
            Assertions.assertEquals(JobStatus.FAILED, coordinator.getJobStatus(id));
            Assertions.assertFalse(registrations.containsKey(id));

            // After the external issue is fixed, resubmitting with the same job ID must succeed.
            coordinator.submitJob(id, data, false).get(15, TimeUnit.SECONDS);
            Assertions.assertNotNull(coordinator.getJobMaster(id));
        } finally {
            ReflectionUtils.setField(coordinator, "runningJobStateIMap", states);
            coordinator.cancelJob(id).get(15, TimeUnit.SECONDS);
        }
    }

    @Test
    void failedQueueInsertionAfterInitializationCannotResurrectOnTakeover() throws Exception {
        verifySubmissionFailure(false, false);
    }

    @Test
    void submissionFailureWaitsForDurableDecision() throws Exception {
        verifySubmissionFailure(true, false);
    }

    @Test
    void failedSubmissionResumesAfterStateWasRemoved() throws Exception {
        verifySubmissionFailure(false, true);
    }

    private void verifySubmissionFailure(boolean loseLock, boolean failRetirement)
            throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        PeekBlockingQueue<PendingJobInfo> original = coordinator.getPendingJobQueue();
        PeekBlockingQueue<PendingJobInfo> broken =
                Mockito.spy(new PeekBlockingQueue<>(PendingJobInfo::getJobId));
        doThrow(new IllegalStateException("queue unavailable")).when(broken).put(Mockito.any());
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> states =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        Data data = createJobData(id, false, "stream_fake_to_console.conf");
        IMap<Long, JobInfo> flaky = Mockito.spy(registrations);
        CountDownLatch unavailable = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        if (loseLock) {
            Mockito.doAnswer(
                            call -> {
                                unavailable.countDown();
                                if (resume.getCount() > 0) {
                                    throw new RetryableHazelcastException(
                                            "registration unavailable");
                                }
                                return call.callRealMethod();
                            })
                    .when(flaky)
                    .lock(id);
        }
        if (failRetirement) {
            Mockito.doThrow(new RetryableHazelcastException("retirement delayed"))
                    .doCallRealMethod()
                    .when(flaky)
                    .remove(Mockito.eq(id), Mockito.any(JobInfo.class));
        }
        try {
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", flaky);
            ReflectionUtils.setField(coordinator, "pendingJobQueue", broken);
            var submission = coordinator.submitJob(id, data, false);
            if (loseLock) {
                Assertions.assertTrue(unavailable.await(20, TimeUnit.SECONDS));
                Assertions.assertThrows(
                        java.util.concurrent.TimeoutException.class,
                        () -> submission.get(500, TimeUnit.MILLISECONDS));
                resume.countDown();
            }
            Assertions.assertThrows(CompletionException.class, submission::join);
            await().atMost(10, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    !registrations.containsKey(id)
                                            && !coordinator.isRecoveryUnresolved(id));
            Assertions.assertEquals(JobStatus.FAILED, coordinator.getJobStatus(id));
            Assertions.assertFalse(coordinator.isRecoveryUnresolved(id));
            ReflectionUtils.setField(coordinator, "pendingJobQueue", original);
            JobInfo remaining = registrations.get(id);
            if (remaining != null) {
                coordinator.restoreJobFromMasterActiveSwitch(id, remaining);
            }
            Assertions.assertNull(coordinator.getJobMaster(id));
            Assertions.assertEquals(
                    JobStatus.FAILED, coordinator.waitForJobComplete(id).join().getStatus());
        } finally {
            resume.countDown();
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", registrations);
            ReflectionUtils.setField(coordinator, "pendingJobQueue", original);
            registrations.remove(id);
            states.remove(id);
        }
    }

    @Test
    void temporaryFailureDuringTerminalCleanupCannotStrandRecovery() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        JobInfo run = JobInfo.newRun(100L, createJobData(id, false));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> states =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Long, JobInfo> flaky = Mockito.spy(registrations);
        doThrow(new RetryableHazelcastException("partition moving"))
                .doCallRealMethod()
                .when(flaky)
                .lock(id);
        try {
            registrations.put(id, run);
            states.put(id, JobStatus.FINISHED);
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", flaky);
            coordinator.restoreAllRunningJobFromMasterNodeSwitch(
                    activation(coordinator),
                    new java.util.ArrayList<>(List.of(Map.entry(id, run))));
            await().atMost(10, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    !registrations.containsKey(id)
                                            && !coordinator.isRecoveryUnresolved(id));
            Assertions.assertEquals(JobStatus.FINISHED, coordinator.getJobStatus(id));
        } finally {
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", registrations);
            registrations.remove(id);
            states.remove(id);
        }
    }

    @Test
    void exhaustedRegistrationReadsResumeInTheSameActivation() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        UUID owner = activation(coordinator);
        long id = System.currentTimeMillis();
        JobInfo run = JobInfo.newRun(100L, createJobData(id, false));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Long, JobInfo> flaky = Mockito.spy(registrations);
        CountDownLatch available = new CountDownLatch(1);
        Mockito.doAnswer(
                        call -> {
                            if (available.getCount() > 0) {
                                throw new RetryableHazelcastException("partition unavailable");
                            }
                            return call.callRealMethod();
                        })
                .when(flaky)
                .getEntryView(id);
        try {
            registrations.put(id, run);
            state.put(id, JobStatus.FINISHED);
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", flaky);
            coordinator.restoreAllRunningJobFromMasterNodeSwitch(
                    owner, new java.util.ArrayList<>(List.of(Map.entry(id, run))));
            Assertions.assertTrue(coordinator.isRecoveryUnresolved(id));
            Assertions.assertEquals(run, registrations.get(id));
            Assertions.assertThrows(
                    JobRestoreInProgressException.class, () -> coordinator.cancelJob(id).join());
            available.countDown();
            await().atMost(15, TimeUnit.SECONDS).until(() -> !coordinator.isRecoveryUnresolved(id));
            Assertions.assertEquals(owner, activation(coordinator));
            Assertions.assertEquals(JobStatus.FINISHED, coordinator.getJobStatus(id));
            Assertions.assertFalse(registrations.containsKey(id));
        } finally {
            available.countDown();
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", registrations);
            registrations.remove(id, run);
            state.remove(id);
        }
    }

    @Test
    void delayDoesNotLoseTheRunWhenRecoveryDispatchIsRejected() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        JobInfo run = JobInfo.newRun(100L, createJobData(id, false));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Long, JobInfo> flaky = Mockito.spy(registrations);
        doThrow(new RetryableHazelcastException("partition moving"))
                .doThrow(new RetryableHazelcastException("partition still moving"))
                .doCallRealMethod()
                .when(flaky)
                .getEntryView(id);
        ExecutorService original =
                (ExecutorService)
                        ReflectionUtils.getField(coordinator, "executorService").orElseThrow();
        ExecutorService saturated =
                Mockito.mock(
                        ExecutorService.class, org.mockito.AdditionalAnswers.delegatesTo(original));
        CountDownLatch rejected = new CountDownLatch(1);
        Mockito.doAnswer(
                        call -> {
                            rejected.countDown();
                            throw new RejectedExecutionException("coordinator busy");
                        })
                .when(saturated)
                .execute(Mockito.any());
        try {
            registrations.put(id, run);
            state.put(id, JobStatus.FINISHED);
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", flaky);
            ReflectionUtils.setField(coordinator, "executorService", saturated);
            coordinator.restoreAllRunningJobFromMasterNodeSwitch(
                    activation(coordinator),
                    new java.util.ArrayList<>(List.of(Map.entry(id, run))));
            Assertions.assertTrue(rejected.await(10, TimeUnit.SECONDS));
            ReflectionUtils.setField(coordinator, "executorService", original);
            await().atMost(10, TimeUnit.SECONDS).until(() -> !coordinator.isRecoveryUnresolved(id));
            Assertions.assertFalse(registrations.containsKey(id));
            Assertions.assertEquals(JobStatus.FINISHED, coordinator.getJobStatus(id));
        } finally {
            ReflectionUtils.setField(coordinator, "executorService", original);
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", registrations);
            registrations.remove(id, run);
            state.remove(id);
        }
    }

    @Test
    void delayedCancellationCannotAcknowledgeAWithdrawnRestore() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        ExecutorService original =
                (ExecutorService)
                        ReflectionUtils.getField(coordinator, "executorService").orElseThrow();
        ExecutorService delayed =
                Mockito.mock(
                        ExecutorService.class, org.mockito.AdditionalAnswers.delegatesTo(original));
        AtomicReference<Runnable> cancellation = new AtomicReference<>();
        Mockito.doAnswer(
                        call -> {
                            cancellation.set(call.getArgument(0));
                            return null;
                        })
                .when(delayed)
                .execute(Mockito.any());
        JobMaster master = Mockito.mock(JobMaster.class);
        Mockito.when(master.getJobId()).thenReturn(id);
        Mockito.when(master.getPhysicalPlan()).thenReturn(Mockito.mock(PhysicalPlan.class));
        PendingJobInfo pending = PendingJobInfo.staging(PendingSourceState.RESTORE, master);
        coordinator.getPendingJobQueue().put(pending);
        try {
            ReflectionUtils.setField(coordinator, "executorService", delayed);
            org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture<Void> result =
                    coordinator.cancelJob(id);
            Assertions.assertTrue(coordinator.getPendingJobQueue().remove(pending));
            cancellation.get().run();
            CompletionException error =
                    Assertions.assertThrows(CompletionException.class, result::join);
            Assertions.assertInstanceOf(JobRestoreInProgressException.class, error.getCause());
            Mockito.verify(master, Mockito.never()).cancelJob();
        } finally {
            ReflectionUtils.setField(coordinator, "executorService", original);
            coordinator.getPendingJobQueue().remove(pending);
        }
    }

    @Test
    void losingMasterAfterPutWithdrawsTheUnpublishedEntry() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        UUID owner = activation(coordinator);
        PeekBlockingQueue<PendingJobInfo> original = coordinator.getPendingJobQueue();
        PeekBlockingQueue<PendingJobInfo> queue =
                Mockito.spy(new PeekBlockingQueue<>(PendingJobInfo::getJobId));
        JobMaster master = Mockito.mock(JobMaster.class);
        Mockito.when(master.getJobId()).thenReturn(91L);
        PhysicalPlan plan = Mockito.mock(PhysicalPlan.class);
        Mockito.when(master.getPhysicalPlan()).thenReturn(plan);
        Mockito.doAnswer(
                        call -> {
                            call.callRealMethod();
                            Assertions.assertFalse(queue.getById(91L).isPublished());
                            ReflectionUtils.setField(coordinator, "activation", UUID.randomUUID());
                            return null;
                        })
                .when(queue)
                .put(Mockito.any());
        try {
            ReflectionUtils.setField(coordinator, "pendingJobQueue", queue);
            Assertions.assertThrows(
                    JobException.class,
                    () -> coordinator.enqueue(owner, master, PendingSourceState.SUBMIT));
            Assertions.assertFalse(queue.contains(91L));
            Mockito.verify(master).interrupt();
            Mockito.verify(plan, Mockito.never()).updateJobState(Mockito.any());
        } finally {
            ReflectionUtils.setField(coordinator, "activation", owner);
            ReflectionUtils.setField(coordinator, "pendingJobQueue", original);
        }
    }

    @Test
    void publishedSnapshotCannotInitializeAReplacementAtTheSameJobId() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        Data data = createJobData(id, false, "stream_fake_to_console.conf");
        JobInfo previous = JobInfo.newRun(100L, data);
        JobInfo current = JobInfo.newRun(100L, data);
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        try {
            // B has published its state, but its local queue entry is not visible yet.
            registrations.put(id, current);
            state.put(id, JobStatus.INITIALIZING);
            coordinator.restoreJobFromMasterActiveSwitch(id, previous);
            Assertions.assertNull(coordinator.getJobMaster(id));
            Assertions.assertEquals(JobStatus.INITIALIZING, state.get(id));
            Assertions.assertEquals(current, registrations.get(id));
        } finally {
            registrations.remove(id, current);
            state.remove(id);
        }
    }

    @Test
    void interruptedTerminalCleanupCannotTurnFinishedIntoFailedOnNextTakeover() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        JobInfo run = JobInfo.newRun(100L, createJobData(id, false));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Long, JobCleanupRecord> cleanup =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        registrations.put(id, run);
        state.put(id, JobStatus.FINISHED);
        IMap<Long, JobInfo> interrupted = Mockito.spy(registrations);
        doThrow(new IllegalStateException("master lost before registration removal"))
                .when(interrupted)
                .remove(id, run);
        try {
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", interrupted);
            IllegalStateException failure =
                    Assertions.assertThrows(
                            IllegalStateException.class,
                            () -> coordinator.restoreJobFromMasterActiveSwitch(id, run));
            Assertions.assertEquals(
                    "master lost before registration removal", failure.getMessage());
            Assertions.assertFalse(state.containsKey(id));
            Assertions.assertEquals(run.identity(), cleanup.get(id).getOwner());
            Assertions.assertEquals(JobStatus.FINISHED, coordinator.getJobStatus(id));
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", registrations);
            coordinator.restoreJobFromMasterActiveSwitch(id, run);
            Assertions.assertEquals(JobStatus.FINISHED, coordinator.getJobStatus(id));
            Assertions.assertFalse(registrations.containsKey(id));
            Assertions.assertFalse(cleanup.containsKey(id));
        } finally {
            ReflectionUtils.setField(coordinator, "runningJobInfoIMap", registrations);
            state.remove(id);
            registrations.remove(id, run);
            cleanup.remove(id);
        }
    }

    @Test
    void brokenJobMetadataCannotAbortTakeoverOfTheNextJob() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long id = System.currentTimeMillis();
        JobInfo broken = JobInfo.newRun(100L, null);
        JobInfo completed = JobInfo.newRun(101L, createJobData(id + 1, false));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        try {
            registrations.put(id, broken);
            registrations.put(id + 1, completed);
            state.put(id + 1, JobStatus.FINISHED);
            coordinator.restoreAllRunningJobFromMasterNodeSwitch(
                    activation(coordinator),
                    new java.util.ArrayList<>(
                            List.of(Map.entry(id, broken), Map.entry(id + 1, completed))));
            Assertions.assertEquals(broken, registrations.get(id));
            Assertions.assertTrue(coordinator.isRecoveryUnresolved(id));
            Assertions.assertNull(coordinator.getJobMaster(id));
            Assertions.assertFalse(registrations.containsKey(id + 1));
            Assertions.assertEquals(JobStatus.FINISHED, coordinator.getJobStatus(id + 1));
        } finally {
            registrations.remove(id, broken);
            registrations.remove(id + 1, completed);
            state.remove(id + 1);
        }
    }

    @Test
    void takeoverFinishesOnlyMatchingCleanupAfterStatusWasRemoved() throws Exception {
        long id = System.currentTimeMillis();
        PipelineLocation pipeline = new PipelineLocation(id, 1);
        JobInfo current = JobInfo.newRun(100L, createJobData(id, false));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Long, JobCleanupRecord> pending =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        try {
            registrations.put(id, current);
            state.put(pipeline, "still present");
            server.getCoordinatorService().restoreJobFromMasterActiveSwitch(id, current);
            Assertions.assertTrue(registrations.containsKey(id));
            Assertions.assertTrue(state.containsKey(pipeline));
            Assertions.assertEquals(
                    JobStatus.FAILED, server.getCoordinatorService().getJobStatus(id));
            Assertions.assertTrue(
                    server.getCoordinatorService()
                            .getJobHistoryService()
                            .getJobDetailState(id)
                            .getErrorMessage()
                            .contains(current.getRunId().toString()));
            pending.put(
                    id,
                    new JobCleanupRecord(
                            current.identity(),
                            JobStatus.FINISHED,
                            stateKeys(id, pipeline),
                            Collections.emptySet(),
                            0L));
            server.getCoordinatorService().restoreJobFromMasterActiveSwitch(id, current);
            Assertions.assertFalse(registrations.containsKey(id));
            Assertions.assertFalse(pending.containsKey(id));
            Assertions.assertFalse(state.containsKey(pipeline));
        } finally {
            registrations.remove(id, current);
            pending.remove(id);
            state.remove(pipeline);
        }
    }

    @Test
    void rejectedSubmissionCannotRemoveAnotherMastersRegistration() {
        long id = System.currentTimeMillis();
        Data data = createJobData(id, false);
        JobInfo winner = JobInfo.newRun(100L, data);
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        registrations.put(id, winner);
        try {
            CompletionException failure =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () -> server.getCoordinatorService().submitJob(id, data, false).join());
            Assertions.assertTrue(failure.getCause().getMessage().contains("registered run"));
            Assertions.assertEquals(winner.identity(), registrations.get(id).identity());
        } finally {
            registrations.remove(id, winner);
        }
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
    void staleCleanupCannotHideAnotherTerminalRunOnTakeover() throws Exception {
        long id = System.currentTimeMillis();
        JobInfo latest = JobInfo.newRun(100L, createJobData(id, false));
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Long, JobCleanupRecord> pending =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);
        IMap<Object, Object> state =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        try {
            registrations.put(id, latest);
            state.put(id, JobStatus.CANCELED);
            pending.put(
                    id,
                    new JobCleanupRecord(
                            JobInfo.newRun(100L, null).identity(),
                            JobStatus.FINISHED,
                            stateKeys(id),
                            Collections.emptySet(),
                            System.currentTimeMillis()));
            server.getCoordinatorService().restoreJobFromMasterActiveSwitch(id, latest);
            Assertions.assertFalse(registrations.containsKey(id));
            Assertions.assertFalse(pending.containsKey(id));
            Assertions.assertFalse(state.containsKey(id));
        } finally {
            registrations.remove(id, latest);
            pending.remove(id);
            state.remove(id);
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
            coordinatorService.restoreJobFromMasterActiveSwitch(jobId, jobInfo);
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

    private static UUID activation(CoordinatorService coordinator) throws Exception {
        Field field = CoordinatorService.class.getDeclaredField("activation");
        field.setAccessible(true);
        return (UUID) field.get(coordinator);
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
        logicalDag.setStartWithSavePoint(isStartWithSavePoint);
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
