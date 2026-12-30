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

package org.apache.seatunnel.engine.server.master;

import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.core.job.PipelineExecutionState;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.exception.RetryableHazelcastException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OWNED;
import static org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.RETRYABLE;

/** Verifies that a restored master keeps using active fixed slots owned by its job. */
public class JobMasterMasterFailoverResourceTest
        extends AbstractSeaTunnelServerTest<JobMasterMasterFailoverResourceTest> {

    private static final int SLOT_NUM = 5;

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig seaTunnelConfig = super.loadSeaTunnelConfig();
        SlotServiceConfig slotServiceConfig =
                seaTunnelConfig.getEngineConfig().getSlotServiceConfig();
        slotServiceConfig.setDynamicSlot(false);
        slotServiceConfig.setSlotNum(SLOT_NUM);
        return seaTunnelConfig;
    }

    @Test
    void takingOverAnUnsentSavepointRestoresRunning() throws Exception {
        long id = instance.getFlakeIdGenerator("master-savepoint").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        var plan = master.getPhysicalPlan();
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.set(id, JobStatus.RUNNING);
        var planRequest = plan.prepareSavepoint(UUID.randomUUID());
        Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, states.get(id));
        ReflectionUtils.setField(master, "masterFailoverRestore", true);
        SubPlan active = Mockito.mock(SubPlan.class);
        Mockito.when(active.getPipelineState()).thenReturn(PipelineStatus.RUNNING);
        Mockito.when(active.getCurrPipelineStatus()).thenReturn(PipelineStatus.RUNNING);
        ReflectionUtils.setField(plan, "pipelineList", List.of(active));
        try {
            plan.startJob();
            Mockito.verify(active).restorePipelineState();
            Assertions.assertEquals(JobStatus.RUNNING, states.get(id));
        } finally {
            master.interrupt();
        }
    }

    @Test
    void aMissingSavepointReceiptMustNotResumeOrReportSuccess() throws Exception {
        long id = instance.getFlakeIdGenerator("unconfirmed-savepoint").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        var plan = master.getPhysicalPlan();
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.set(id, JobStatus.DOING_SAVEPOINT);
        ReflectionUtils.setField(master, "masterFailoverRestore", true);
        SubPlan active = Mockito.mock(SubPlan.class);
        Mockito.when(active.getPipelineState()).thenReturn(PipelineStatus.RUNNING);
        Mockito.when(active.getCurrPipelineStatus()).thenReturn(PipelineStatus.RUNNING);
        ReflectionUtils.setField(plan, "pipelineList", List.of(active));
        try {
            plan.startJob();
            Assertions.assertEquals(JobStatus.FAILING, states.get(id));
            Mockito.verify(active, Mockito.never()).restorePipelineState();
            Mockito.verify(active).markCancelRequested();
        } finally {
            master.interrupt();
        }
    }

    @Test
    void takeoverFencesTheOldSenderBeforeAllowingAnotherRequest() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-fence").newId();
        var data = createJobImmutableInformationData(id);
        long started = System.currentTimeMillis();
        JobMaster original = newJobMaster(id, data);
        JobMaster successor = newJobMaster(id, data);
        try {
            original.init(started, false);
            original.getRunningJobStateIMap().set(id, JobStatus.RUNNING);
            var oldPlan = original.getPhysicalPlan();
            var oldPlanRequest = oldPlan.prepareSavepoint(UUID.randomUUID());
            successor.init(started, true);
            var plan = successor.getPhysicalPlan();
            Assertions.assertEquals(JobStatus.RUNNING, plan.recoverSavepoint());
            var planRequest = plan.prepareSavepoint(UUID.randomUUID());
            Assertions.assertThrows(
                    SeaTunnelEngineException.class, () -> oldPlan.issueSavepoint(oldPlanRequest));
            var request = plan.issueSavepoint(planRequest);
            Assertions.assertFalse(plan.resolveSavepoint(request, false, true));
            Assertions.assertEquals(JobStatus.RUNNING, plan.getJobStatus());
            var retryRequest = plan.prepareSavepoint(UUID.randomUUID());
            var retry = plan.issueSavepoint(retryRequest);
            Assertions.assertFalse(plan.resolveSavepoint(request, true, false));
            Assertions.assertTrue(plan.resolveSavepoint(retry, true, false));
            Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, plan.getJobStatus());
        } finally {
            original.interrupt();
            successor.interrupt();
        }
    }

    @Test
    void issuedSavepointCannotBeConfirmedAfterTwoElections() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-uncertain").newId();
        var data = createJobImmutableInformationData(id);
        long started = System.currentTimeMillis();
        JobMaster original = newJobMaster(id, data);
        JobMaster successor = newJobMaster(id, data);
        JobMaster latest = newJobMaster(id, data);
        try {
            original.init(started, false);
            original.getRunningJobStateIMap().set(id, JobStatus.RUNNING);
            var oldPlan = original.getPhysicalPlan();
            var oldPlanRequest = oldPlan.prepareSavepoint(UUID.randomUUID());
            var request = oldPlan.issueSavepoint(oldPlanRequest);
            successor.init(started, true);
            Assertions.assertEquals(
                    JobStatus.FAILING, successor.getPhysicalPlan().recoverSavepoint());
            latest.init(started, true);
            Assertions.assertEquals(JobStatus.FAILING, latest.getPhysicalPlan().recoverSavepoint());
            Assertions.assertFalse(oldPlan.resolveSavepoint(request, true, false));
            Assertions.assertEquals(JobStatus.FAILING, oldPlan.getJobStatus());
        } finally {
            original.interrupt();
            successor.interrupt();
            latest.interrupt();
        }
    }

    @Test
    void confirmedSavepointWaitsForTheLastPipelineAndCannotCrossRuns() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-confirmed").newId();
        var data = createJobImmutableInformationData(id);
        long started = System.currentTimeMillis();
        JobMaster master = newJobMaster(id, data);
        JobMaster successor = newJobMaster(id, data);
        JobMaster other = newJobMaster(id, data);
        try {
            master.init(started, false);
            var states = master.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            var plan = master.getPhysicalPlan();
            var planRequest = plan.prepareSavepoint(UUID.randomUUID());
            Assertions.assertTrue(
                    plan.resolveSavepoint(plan.issueSavepoint(planRequest), true, false));
            Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, plan.getJobStatus());
            successor.init(started, true);
            Assertions.assertEquals(
                    JobStatus.DOING_SAVEPOINT, successor.getPhysicalPlan().recoverSavepoint());
            other.init(new JobRunIdentity(started, UUID.randomUUID()), true);
            Assertions.assertEquals(JobStatus.FAILING, other.getPhysicalPlan().recoverSavepoint());
        } finally {
            master.interrupt();
            successor.interrupt();
            other.interrupt();
        }
    }

    @Test
    void confirmedSavepointRetriesFinalizationWithoutAnotherBarrier() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-finalization").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        try {
            var plan = master.getPhysicalPlan();
            var states = master.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            var end = new CompletableFuture<JobResult>();
            ReflectionUtils.setField(plan, "jobEndFuture", end);
            ReflectionUtils.setField(plan, "isRunning", true);
            ReflectionUtils.setField(plan, "finishedPipelineNum", new AtomicInteger(1));
            var unavailable = Mockito.spy(states);
            ReflectionUtils.setField(plan, "runningJobStateIMap", unavailable);
            Mockito.doAnswer(
                            call -> {
                                Object result = call.callRealMethod();
                                Mockito.doThrow(
                                                new RetryableHazelcastException(
                                                        "lost first read after confirmation"))
                                        .doCallRealMethod()
                                        .when(unavailable)
                                        .get(id);
                                return result;
                            })
                    .when(unavailable)
                    .replace(
                            Mockito.anyString(),
                            Mockito.startsWith("ISSUED/"),
                            Mockito.startsWith("CONFIRMED/"));
            var manager = Mockito.mock(CheckpointManager.class);
            ReflectionUtils.setField(master, "checkpointManager", manager);
            var completed = new CompletableFuture<CheckpointCoordinatorState>();
            completed.complete(
                    new CheckpointCoordinatorState(CheckpointCoordinatorStatus.SUSPEND, null));
            Mockito.doReturn(
                            new PassiveCompletableFuture[] {
                                new PassiveCompletableFuture<>(completed)
                            })
                    .when(manager)
                    .triggerSavePointsAndWaitComplete();
            Assertions.assertTrue(master.savePoint().get(12, TimeUnit.SECONDS));
            Mockito.verify(manager).triggerSavePointsAndWaitComplete();
            Assertions.assertEquals(JobStatus.SAVEPOINT_DONE, states.get(id));
            Assertions.assertTrue(end.isDone());
        } finally {
            master.interrupt();
        }
    }

    @Test
    void lostFailingReplyResumesOnlyTheMatchingSavepoint() throws Exception {
        long id = instance.getFlakeIdGenerator("lost-stop-write").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        try {
            var plan = master.getPhysicalPlan();
            var states = master.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            SubPlan running = Mockito.mock(SubPlan.class);
            Mockito.when(running.getPipelineState()).thenReturn(PipelineStatus.RUNNING);
            ReflectionUtils.setField(plan, "pipelineList", List.of(running));
            var request = plan.issueSavepoint(plan.prepareSavepoint(UUID.randomUUID()));
            var unavailable = Mockito.spy(states);
            ReflectionUtils.setField(plan, "runningJobStateIMap", unavailable);
            Mockito.doAnswer(
                            call -> {
                                call.callRealMethod();
                                Mockito.doThrow(new RetryableHazelcastException("first read"))
                                        .doThrow(new RetryableHazelcastException("second read"))
                                        .doCallRealMethod()
                                        .when(unavailable)
                                        .get(id);
                                throw new RetryableHazelcastException("lost FAILING reply");
                            })
                    .when(unavailable)
                    .replace(id, JobStatus.DOING_SAVEPOINT, JobStatus.FAILING);
            Assertions.assertThrows(
                    RetryableHazelcastException.class,
                    () -> plan.resolveSavepoint(request, false, false));
            Assertions.assertEquals(JobStatus.FAILING, states.get(id));
            Assertions.assertFalse(plan.resolveSavepoint(UUID.randomUUID(), false, false));
            Mockito.verify(running, Mockito.never()).stopPipelineWithCheckpointFallback();
            Assertions.assertFalse(plan.resolveSavepoint(request, false, false));
            Mockito.verify(running).stopPipelineWithCheckpointFallback();
            Assertions.assertFalse(master.isNeedRestore());
        } finally {
            master.interrupt();
        }
    }

    @Test
    void uncertainSavepointResumesInterruptedPipelineStop() throws Exception {
        long id = instance.getFlakeIdGenerator("stop-retry").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        try {
            var plan = master.getPhysicalPlan();
            var states = master.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            SubPlan first = Mockito.mock(SubPlan.class);
            SubPlan second = Mockito.mock(SubPlan.class);
            Mockito.when(first.getPipelineState())
                    .thenReturn(PipelineStatus.RUNNING, PipelineStatus.FINISHED);
            Mockito.when(second.getPipelineState()).thenReturn(PipelineStatus.RUNNING);
            Mockito.doThrow(new RetryableHazelcastException("lost pipeline read"))
                    .when(first)
                    .stopPipelineWithCheckpointFallback();
            ReflectionUtils.setField(plan, "pipelineList", List.of(first, second));
            var request = plan.issueSavepoint(plan.prepareSavepoint(UUID.randomUUID()));
            Assertions.assertThrows(
                    RetryableHazelcastException.class,
                    () -> plan.resolveSavepoint(request, false, false));
            Assertions.assertEquals(JobStatus.FAILING, states.get(id));
            Assertions.assertFalse(plan.resolveSavepoint(request, false, false));
            Mockito.verify(second).stopPipelineWithCheckpointFallback();
            Mockito.verify(first).stopPipelineWithCheckpointFallback();
            Assertions.assertFalse(master.isNeedRestore());
        } finally {
            master.interrupt();
        }
    }

    @Test
    void failedPipelineWaitsForDurableSavepointDecisionBeforeRetirement() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-last-failure").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        try {
            var plan = master.getPhysicalPlan();
            var states = master.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            // Run the completion callback inline so it always beats the savepoint decision.
            var owner = Mockito.spy(master);
            var direct = Mockito.mock(ExecutorService.class);
            Mockito.doAnswer(
                            call -> {
                                call.<Runnable>getArgument(0).run();
                                return null;
                            })
                    .when(direct)
                    .execute(Mockito.any(Runnable.class));
            Mockito.doReturn(direct).when(owner).getExecutorService();
            ReflectionUtils.setField(plan, "jobMaster", owner);
            var pipeline = Mockito.mock(SubPlan.class);
            var completion = new CompletableFuture<PipelineExecutionState>();
            Mockito.doReturn(new PassiveCompletableFuture<>(completion))
                    .when(pipeline)
                    .initStateFuture();
            ReflectionUtils.setField(plan, "pipelineList", List.of(pipeline));
            var end = plan.initStateFuture();
            ReflectionUtils.setField(plan, "isRunning", true);
            UUID request = plan.issueSavepoint(plan.prepareSavepoint(UUID.randomUUID()));
            completion.complete(
                    new PipelineExecutionState(1, PipelineStatus.FAILED, "writer failed"));
            Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, states.get(id));
            Assertions.assertFalse(end.isDone());
            Assertions.assertFalse(plan.resolveSavepoint(request, false, false));
            Assertions.assertEquals("UNCERTAIN/" + request, states.get(plan.savepointStateKey()));
            Assertions.assertEquals(JobStatus.FAILED, end.get(10, TimeUnit.SECONDS).getStatus());
        } finally {
            master.interrupt();
        }
    }

    @Test
    void partialSavepointDoesNotBecomeUserCancellation() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-mixed").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        try {
            var plan = master.getPhysicalPlan();
            var states = master.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            ReflectionUtils.setField(
                    plan,
                    "pipelineList",
                    List.of(Mockito.mock(SubPlan.class), Mockito.mock(SubPlan.class)));
            var end = new CompletableFuture<JobResult>();
            ReflectionUtils.setField(plan, "jobEndFuture", end);
            ReflectionUtils.setField(plan, "isRunning", true);
            var request = plan.issueSavepoint(plan.prepareSavepoint(UUID.randomUUID()));
            ReflectionUtils.setField(plan, "finishedPipelineNum", new AtomicInteger(2));
            Assertions.assertFalse(plan.resolveSavepoint(request, false, false));
            Assertions.assertEquals(JobStatus.FAILED, states.get(id));
            Assertions.assertTrue(end.isDone());
        } finally {
            master.interrupt();
        }
    }

    @Test
    void savepointEventsAreOutsideTheJobLock() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-listener").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        try {
            var plan = master.getPhysicalPlan();
            var states = master.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            var owner = Mockito.spy(master);
            var coordinator = Mockito.mock(CoordinatorService.class);
            var processor = Mockito.mock(EventProcessor.class);
            Mockito.doReturn(coordinator).when(owner).getCoordinatorService();
            Mockito.when(coordinator.getEventProcessor()).thenReturn(processor);
            ReflectionUtils.setField(plan, "jobMaster", owner);
            var config = Mockito.spy(master.getEngineConfig());
            Mockito.doReturn(true).when(config).isReportNonTerminalJobState();
            ReflectionUtils.setField(plan, "engineConfig", config);
            var events = new ArrayList<Boolean>();
            Mockito.doAnswer(
                            call -> {
                                events.add(states.isLocked(id));
                                return null;
                            })
                    .when(processor)
                    .process(Mockito.any());
            var request = plan.issueSavepoint(plan.prepareSavepoint(UUID.randomUUID()));
            plan.resolveSavepoint(request, false, true);
            Assertions.assertEquals(List.of(false, false), events);
        } finally {
            master.interrupt();
        }
    }

    @Test
    void savepointReceiptRetryNeverDispatchesAnotherBarrier() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-lost-reply").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        try {
            var plan = master.getPhysicalPlan();
            var states = master.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            var unavailable = Mockito.spy(states);
            ReflectionUtils.setField(plan, "runningJobStateIMap", unavailable);
            var manager = Mockito.mock(CheckpointManager.class);
            ReflectionUtils.setField(master, "checkpointManager", manager);
            Mockito.doAnswer(
                            call -> {
                                call.callRealMethod();
                                Mockito.doThrow(
                                                new RetryableHazelcastException(
                                                        "receipt lookup migrating"))
                                        .doCallRealMethod()
                                        .when(unavailable)
                                        .get(Mockito.anyString());
                                throw new RetryableHazelcastException(
                                        "receipt applied but reply lost");
                            })
                    .when(unavailable)
                    .replace(
                            Mockito.anyString(),
                            Mockito.startsWith("ISSUED/"),
                            Mockito.startsWith("CONFIRMED/"));
            var completed = new CompletableFuture<CheckpointCoordinatorState>();
            completed.complete(
                    new CheckpointCoordinatorState(CheckpointCoordinatorStatus.SUSPEND, null));
            var response = new PassiveCompletableFuture<>(completed);
            Mockito.doReturn(new PassiveCompletableFuture[] {response})
                    .when(manager)
                    .triggerSavePointsAndWaitComplete();
            Assertions.assertTrue(master.savePoint().get(12, TimeUnit.SECONDS));
            Mockito.verify(manager).triggerSavePointsAndWaitComplete();
            Mockito.verify(unavailable)
                    .replace(
                            Mockito.anyString(),
                            Mockito.startsWith("ISSUED/"),
                            Mockito.startsWith("CONFIRMED/"));
            Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, states.get(id));
        } finally {
            master.interrupt();
        }
    }

    @Test
    void transientReadBeforeSavepointDispatchDoesNotStrandTheJob() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-issue-retry").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        try {
            var plan = master.getPhysicalPlan();
            var states = master.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            var planRequest = plan.prepareSavepoint(UUID.randomUUID());
            var unavailable = Mockito.spy(states);
            ReflectionUtils.setField(plan, "runningJobStateIMap", unavailable);
            Mockito.doThrow(new RetryableHazelcastException("partition migrating"))
                    .doCallRealMethod()
                    .when(unavailable)
                    .get(id);
            var token = plan.issueSavepoint(planRequest);
            Assertions.assertFalse(plan.resolveSavepoint(token, false, true));
            Assertions.assertEquals(JobStatus.RUNNING, states.get(id));
        } finally {
            master.interrupt();
        }
    }

    @Test
    void cancellationAfterAllPipelineCallbacksWinsOverTheLateReceipt() throws Exception {
        for (boolean force : List.of(false, true)) {
            long id = instance.getFlakeIdGenerator("savepoint-stop").newId();
            JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
            master.init(System.currentTimeMillis(), false);
            try {
                var plan = master.getPhysicalPlan();
                var states = master.getRunningJobStateIMap();
                states.set(id, JobStatus.RUNNING);
                var active = Mockito.mock(SubPlan.class);
                ReflectionUtils.setField(plan, "pipelineList", List.of(active));
                ReflectionUtils.setField(plan, "isRunning", true);
                var end = new CompletableFuture<JobResult>();
                ReflectionUtils.setField(plan, "jobEndFuture", end);
                var planRequest = plan.prepareSavepoint(UUID.randomUUID());
                var token = plan.issueSavepoint(planRequest);
                ReflectionUtils.setField(plan, "finishedPipelineNum", new AtomicInteger(1));
                if (force) {
                    plan.stopJob();
                } else {
                    plan.cancelJob();
                }
                Assertions.assertFalse(plan.resolveSavepoint(token, true, false));
                Assertions.assertEquals(JobStatus.CANCELED, states.get(id));
                Assertions.assertTrue(end.isDone());
            } finally {
                master.interrupt();
            }
        }
    }

    @Test
    void staleRecoveryCannotFollowTheNextSavepointRequest() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-overlap").newId();
        var data = createJobImmutableInformationData(id);
        JobMaster original = newJobMaster(id, data);
        JobMaster stale = newJobMaster(id, data);
        JobMaster latest = newJobMaster(id, data);
        long started = System.currentTimeMillis();
        try {
            original.init(started, false);
            var states = original.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            original.getPhysicalPlan().savepointJob();
            stale.init(started, true);
            latest.init(started, true);
            var oldPlan = stale.getPhysicalPlan();
            var next = latest.getPhysicalPlan();
            var interleaved = Mockito.spy(states);
            ReflectionUtils.setField(oldPlan, "runningJobStateIMap", interleaved);
            var second = new AtomicReference<UUID>();
            Mockito.doAnswer(
                            invocation -> {
                                Assertions.assertEquals(JobStatus.RUNNING, next.recoverSavepoint());
                                var nextRequest = next.prepareSavepoint(UUID.randomUUID());
                                second.set(next.issueSavepoint(nextRequest));
                                return invocation.callRealMethod();
                            })
                    .when(interleaved)
                    .replace(
                            Mockito.anyString(),
                            Mockito.startsWith("PREPARED/"),
                            Mockito.startsWith("WITHDRAWN/"));
            try {
                oldPlan.recoverSavepoint();
            } catch (SeaTunnelEngineException staleOwner) {
                Assertions.assertNotNull(second.get());
            }
            Assertions.assertNotNull(second.get());
            Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, states.get(id));
            Assertions.assertTrue(next.resolveSavepoint(second.get(), true, false));
        } finally {
            original.interrupt();
            stale.interrupt();
            latest.interrupt();
        }
    }

    @Test
    void jobCleanupOwnsTheSavepointReceiptOfItsRun() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint-cleanup").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        var run = new JobRunIdentity(123L, UUID.randomUUID());
        master.init(run, false);
        try {
            var states = master.getRunningJobStateIMap();
            states.set(id, JobStatus.RUNNING);
            master.getPhysicalPlan().savepointJob();
            String receipt = "checkpoint_state_" + id + "_savepoint_" + run.getRunId();
            Assertions.assertTrue(states.containsKey(receipt));
            var create = JobMaster.class.getDeclaredMethod("createJobCleanupRecord");
            create.setAccessible(true);
            var record = (JobCleanupRecord) create.invoke(master);
            Assertions.assertTrue(record.getStateKeys().contains(receipt));
        } finally {
            master.interrupt();
        }
    }

    @Test
    void retiringDuringSlotHandoffStopsTheCurrentAndFollowingPipelines() throws Exception {
        long id = instance.getFlakeIdGenerator("master-retiring").newId();
        JobMaster master = Mockito.spy(newJobMaster(id, createJobImmutableInformationData(id)));
        master.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(master.preApplyResources());
        var plan = master.getPhysicalPlan();
        SubPlan first = Mockito.spy(plan.getPipelineList().get(0));
        SubPlan second = Mockito.mock(SubPlan.class);
        Mockito.when(second.getCurrPipelineStatus()).thenReturn(PipelineStatus.CREATED);
        Mockito.doNothing().when(first).updatePipelineState(PipelineStatus.DEPLOYING);
        ReflectionUtils.setField(plan, "pipelineList", List.of(first, second));
        var owner = first.getPipelineLocation();
        Mockito.doAnswer(
                        call -> {
                            call.callRealMethod();
                            master.interrupt();
                            return null;
                        })
                .when(master)
                .setOwnedSlotProfiles(Mockito.eq(owner), Mockito.anyMap());
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> owners =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        var manager = server.getCoordinatorService().getResourceManager();
        try {
            Assertions.assertThrows(java.util.concurrent.CompletionException.class, master::run);
            var published = owners.get(first.getPipelineLocation());
            Assertions.assertFalse(published.isEmpty());
            Assertions.assertTrue(published.values().stream().allMatch(manager::slotActiveCheck));
            Assertions.assertAll(
                    () ->
                            Mockito.verify(first, Mockito.never())
                                    .updatePipelineState(PipelineStatus.DEPLOYING),
                    () -> Mockito.verify(second, Mockito.never()).startSubPlanStateProcess(),
                    () -> Assertions.assertEquals(JobStatus.SCHEDULED, plan.getJobStatus()));
        } finally {
            var slots = owners.remove(first.getPipelineLocation());
            if (slots != null) {
                manager.releaseResources(id, new ArrayList<>(slots.values())).join();
            }
            master.interrupt();
        }
    }

    @Test
    void runningPublicationRetriesOnlyStateAfterReattaching() throws Exception {
        long id = instance.getFlakeIdGenerator("master-publish-running").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        var plan = master.getPhysicalPlan();
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.set(id, JobStatus.SCHEDULED);
        var unavailable = Mockito.spy(states);
        ReflectionUtils.setField(plan, "runningJobStateIMap", unavailable);
        ReflectionUtils.setField(master, "masterFailoverRestore", true);
        SubPlan active = Mockito.mock(SubPlan.class);
        Mockito.when(active.getPipelineState()).thenReturn(PipelineStatus.RUNNING);
        Mockito.when(active.getCurrPipelineStatus()).thenReturn(PipelineStatus.RUNNING);
        ReflectionUtils.setField(plan, "pipelineList", List.of(active));
        Mockito.doAnswer(
                        call -> {
                            Mockito.doThrow(new RetryableHazelcastException("partition migrating"))
                                    .doCallRealMethod()
                                    .when(unavailable)
                                    .get(id);
                            return null;
                        })
                .when(active)
                .restorePipelineState();
        Mockito.doAnswer(
                        call -> {
                            call.callRealMethod();
                            throw new RetryableHazelcastException("running reply lost");
                        })
                .when(unavailable)
                .replace(id, JobStatus.SCHEDULED, JobStatus.RUNNING);
        try {
            plan.startJob();
            Assertions.assertEquals(JobStatus.RUNNING, states.get(id));
            Mockito.verify(active).restorePipelineState();
            Mockito.verify(active, Mockito.never()).cancelPipeline();
            Mockito.verify(unavailable).replace(id, JobStatus.SCHEDULED, JobStatus.RUNNING);
        } finally {
            master.interrupt();
        }
    }

    @Test
    void losingLeadershipDuringStartupBackoffReleasesProvisionalSlots() throws Exception {
        assertAbandonedHandoffReturnsAllSlots(true);
    }

    @Test
    void losingLeadershipBeforeRunnerStartsReleasesProvisionalSlots() throws Exception {
        assertAbandonedHandoffReturnsAllSlots(false);
    }

    private void assertAbandonedHandoffReturnsAllSlots(boolean run) throws Exception {
        long id = instance.getFlakeIdGenerator("abandoned-handoff").newId();
        var manager =
                server.awaitCoordinatorService(TimeUnit.SECONDS.toMillis(30)).getResourceManager();
        var master = Mockito.spy(newJobMaster(id, createJobImmutableInformationData(id)));
        master.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(master.preApplyResources());
        List<SlotProfile> slots = new ArrayList<>();
        master.getPhysicalPlan()
                .getPreApplyResourceFutures()
                .values()
                .forEach(future -> slots.add(future.join()));
        try {
            Assertions.assertFalse(slots.isEmpty());
            if (run) {
                IMap<Object, Object> states =
                        nodeEngine.getHazelcastInstance().getMap("runningJobState");
                var unavailable = Mockito.spy(states);
                Mockito.doThrow(new RetryableHazelcastException("partition migrating"))
                        .when(unavailable)
                        .get(id);
                ReflectionUtils.setField(
                        master.getPhysicalPlan(), "runningJobStateIMap", unavailable);
                var waiting = new java.util.concurrent.CountDownLatch(1);
                Mockito.doAnswer(
                                call -> {
                                    waiting.countDown();
                                    return call.callRealMethod();
                                })
                        .when(master)
                        .awaitStartupRetry();
                var runner = java.util.concurrent.CompletableFuture.runAsync(master::run);
                Assertions.assertTrue(waiting.await(8, TimeUnit.SECONDS));
                master.interrupt();
                Assertions.assertThrows(
                        ExecutionException.class, () -> runner.get(8, TimeUnit.SECONDS));
            } else {
                master.interrupt();
            }
            Assertions.assertTrue(
                    slots.stream().noneMatch(manager::slotActiveCheck),
                    "Abandoned grants are still active");
            List<SlotProfile> next = new ArrayList<>();
            try {
                for (int index = 0; index < SLOT_NUM; index++) {
                    next.add(
                            manager.applyResource(id + 1, new ResourceProfile(), null)
                                    .get(5, TimeUnit.SECONDS));
                }
                Assertions.assertEquals(SLOT_NUM, next.size());
            } finally {
                manager.releaseResources(id + 1, next).join();
            }
        } finally {
            master.interrupt();
            manager.releaseResources(id, slots).join();
        }
    }

    @Test
    void repeatedPipelinePartitionFailureCannotTurnCancellationIntoDeployment() throws Exception {
        long id = instance.getFlakeIdGenerator("master-pipeline-unavailable").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.set(id, JobStatus.CANCELING);
        var pipeline = master.getPhysicalPlan().getPipelineList().get(0);
        var unavailable = Mockito.spy(states);
        Mockito.doThrow(new RetryableHazelcastException("pipeline partition unavailable"))
                .doThrow(new RetryableHazelcastException("pipeline partition moving"))
                .doCallRealMethod()
                .when(unavailable)
                .get(pipeline.getPipelineLocation());
        ReflectionUtils.setField(pipeline, "runningJobStateIMap", unavailable);
        assertRunnerCompletes(master, JobStatus.CANCELED);
        Mockito.verify(unavailable, Mockito.never())
                .set(pipeline.getPipelineLocation(), PipelineStatus.SCHEDULED);
    }

    @Test
    void consecutiveReadFailuresDoNotAbandonCancellation() throws Exception {
        long id = instance.getFlakeIdGenerator("master-unavailable").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.set(id, JobStatus.CANCELING);
        var unavailable = Mockito.spy(states);
        Mockito.doThrow(new RetryableHazelcastException("start read failed"))
                .doThrow(new RetryableHazelcastException("start read failed again"))
                .doThrow(new RetryableHazelcastException("still unavailable"))
                .doThrow(new RetryableHazelcastException("still unavailable"))
                .doCallRealMethod()
                .when(unavailable)
                .get(id);
        ReflectionUtils.setField(master.getPhysicalPlan(), "runningJobStateIMap", unavailable);
        assertRunnerCompletes(master, JobStatus.CANCELED);
    }

    @Test
    void failureBeforePipelineStartDrainsEvenUnstartedPipelines() throws Exception {
        long id = instance.getFlakeIdGenerator("master-before-schedule").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.set(id, JobStatus.PENDING);
        failNextTimestampRead(master, id, new IllegalStateException("schedule failed"));
        assertRunnerCompletes(master, JobStatus.FAILED);
    }

    @Test
    void uncommittedRejectionDoesNotMaskARealFailure() throws Exception {
        long id = instance.getFlakeIdGenerator("master-uncertain-reject").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.set(id, JobStatus.PENDING);
        failNextTimestampRead(master, id, new RetryableHazelcastException("timestamp unavailable"));
        PhysicalPlan plan = master.getPhysicalPlan();
        Assertions.assertThrows(
                RetryableHazelcastException.class,
                () -> plan.rejectBeforeStart(new IllegalStateException("not enough resources")));
        Assertions.assertEquals(JobStatus.PENDING, plan.getJobStatus());
        plan.abortStartup(new IllegalStateException("actual failure"));
        JobResult result = master.getJobMasterCompleteFuture().get(12, TimeUnit.SECONDS);
        Assertions.assertEquals(JobStatus.FAILED, result.getStatus());
        Assertions.assertTrue(result.getError().contains("actual failure"), result.getError());
    }

    private void failNextTimestampRead(JobMaster master, long id, RuntimeException failure) {
        PhysicalPlan plan = master.getPhysicalPlan();
        IMap<?, ?> timestamps =
                (IMap<?, ?>)
                        ReflectionUtils.getField(plan, "runningJobStateTimestampsIMap")
                                .orElseThrow();
        var unavailable = Mockito.spy(timestamps);
        Mockito.doThrow(failure).doCallRealMethod().when(unavailable).get(id);
        ReflectionUtils.setField(plan, "runningJobStateTimestampsIMap", unavailable);
    }

    private void assertRunnerCompletes(JobMaster master, JobStatus expected) throws Exception {
        var runner = java.util.concurrent.CompletableFuture.runAsync(master::run);
        try {
            JobResult result = master.getJobMasterCompleteFuture().get(12, TimeUnit.SECONDS);
            Assertions.assertEquals(expected, result.getStatus());
            runner.get(5, TimeUnit.SECONDS);
        } finally {
            master.interrupt();
        }
    }

    @Test
    void takeoverAllocatesOnlyForPipelinesThatNeedTheirFirstDeployment() throws Exception {
        for (PipelineStatus status :
                List.of(
                        PipelineStatus.SCHEDULED,
                        PipelineStatus.DEPLOYING,
                        PipelineStatus.RUNNING)) {
            long id = instance.getFlakeIdGenerator("master-reattach").newId();
            Data data = createJobImmutableInformationData(id);
            JobMaster original = newJobMaster(id, data);
            original.init(System.currentTimeMillis(), false);
            var pipeline = original.getPhysicalPlan().getPipelineList().get(0);
            IMap<Object, Object> states =
                    nodeEngine.getHazelcastInstance().getMap("runningJobState");
            states.set(id, JobStatus.RUNNING);
            states.set(pipeline.getPipelineLocation(), status);
            JobMaster restored = newJobMaster(id, data);
            restored.init(System.currentTimeMillis(), true);
            try {
                Assertions.assertTrue(restored.preApplyResources());
                Assertions.assertTrue(
                        restored.getPhysicalPlan().getPreApplyResourceFutures().isEmpty(),
                        "Unconsumed grants on takeover of " + status);
            } finally {
                restored.releaseInitialGrants();
                restored.interrupt();
                original.interrupt();
            }
        }
    }

    @Test
    void stoppingAnAlreadyFailingRunnerPreservesFailure() throws Exception {
        long id = instance.getFlakeIdGenerator("master-stop-failing").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        PhysicalPlan plan = master.getPhysicalPlan();
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.put(id, JobStatus.FAILING);
        ReflectionUtils.setField(plan, "isRunning", true);
        try {
            plan.stopJob();
            Assertions.assertEquals(JobStatus.FAILING, plan.getJobStatus());
            plan.cancelJob();
            Assertions.assertEquals(JobStatus.FAILING, plan.getJobStatus());
        } finally {
            states.remove(id);
            master.interrupt();
        }
    }

    @Test
    void transientHistoryFailureCannotStrandTerminalWaiters() throws Exception {
        long id = instance.getFlakeIdGenerator("master-history").newId();
        JobMaster master = Mockito.spy(newJobMaster(id, createJobImmutableInformationData(id)));
        master.init(System.currentTimeMillis(), false);
        Mockito.doThrow(new RetryableHazelcastException("archive unavailable"))
                .doThrow(new RetryableHazelcastException("archive still unavailable"))
                .doCallRealMethod()
                .when(master)
                .cleanJob();
        PhysicalPlan plan = master.getPhysicalPlan();
        plan.transitionBeforeStart(plan.getJobStatus(), JobStatus.FAILED);
        plan.completeJobEndFuture(new JobResult(JobStatus.FAILED, "original failure"));
        JobResult result = master.getJobMasterCompleteFuture().get(12, TimeUnit.SECONDS);
        Assertions.assertEquals(JobStatus.FAILED, result.getStatus());
        Assertions.assertEquals("original failure", result.getError());
        Assertions.assertEquals(
                "original failure",
                server.getCoordinatorService()
                        .getJobHistoryService()
                        .getJobDetailState(id)
                        .getErrorMessage());
        Mockito.verify(master, Mockito.times(3)).cleanJob();
    }

    @Test
    void failedHandoffReturnsOnlyTheSlotsNotYetOwnedByAPipeline() throws Exception {
        long id = instance.getFlakeIdGenerator("master-partial-restore").newId();
        ResourceManager resources =
                server.awaitCoordinatorService(TimeUnit.SECONDS.toMillis(30)).getResourceManager();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(master.preApplyResources());
        SubPlan pipeline = master.getPhysicalPlan().getPipelineList().get(0);
        TaskGroupLocation group = pipeline.getPhysicalVertexList().get(0).getTaskGroupLocation();
        Map<TaskGroupLocation, SlotProfile> grants = new HashMap<>();
        master.getPhysicalPlan()
                .getPreApplyResourceFutures()
                .forEach((location, future) -> grants.put(location, future.join()));
        try {
            Assertions.assertTrue(grants.size() > 1);
            master.acceptInitialGrants();
            SlotProfile handedOff = grants.get(group);
            master.setOwnedSlotProfiles(
                    pipeline.getPipelineLocation(), new HashMap<>(Map.of(group, handedOff)));
            // Another pipeline fails to attach. Releasing twice must not revoke the transferred
            // grant.
            master.releaseInitialGrants();
            master.releaseInitialGrants();
            grants.forEach(
                    (location, slot) ->
                            Assertions.assertEquals(
                                    location.equals(group),
                                    resources.slotActiveCheck(slot),
                                    location.toString()));
        } finally {
            resources.releaseResources(id, new ArrayList<>(grants.values())).join();
            nodeEngine
                    .getHazelcastInstance()
                    .getMap("ownedSlotProfilesIMap")
                    .remove(pipeline.getPipelineLocation());
            master.interrupt();
        }
    }

    @Test
    void cancellationBetweenAllocationAndStartReturnsAllNewSlots() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-cancel-grants").newId();
        ResourceManager manager =
                server.awaitCoordinatorService(TimeUnit.SECONDS.toMillis(30)).getResourceManager();
        JobMaster master = newJobMaster(jobId, createJobImmutableInformationData(jobId));
        master.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(master.preApplyResources());
        List<SlotProfile> fresh = new ArrayList<>();
        master.getPhysicalPlan()
                .getPreApplyResourceFutures()
                .values()
                .forEach(grant -> fresh.add(grant.join()));
        try {
            Assertions.assertFalse(fresh.isEmpty());
            Assertions.assertTrue(fresh.stream().allMatch(manager::slotActiveCheck));
            Assertions.assertTrue(master.getPhysicalPlan().cancelBeforeStart(false));
            IMap<Object, Object> states =
                    nodeEngine.getHazelcastInstance().getMap("runningJobState");
            IMap<Object, Object> unavailable = Mockito.spy(states);
            Mockito.doThrow(new RetryableHazelcastException("start read interrupted"))
                    .doCallRealMethod()
                    .when(unavailable)
                    .get(jobId);
            ReflectionUtils.setField(master.getPhysicalPlan(), "runningJobStateIMap", unavailable);
            master.getPhysicalPlan().startJob();
            master.getJobMasterCompleteFuture().get(20, TimeUnit.SECONDS);
            Assertions.assertTrue(
                    fresh.stream().noneMatch(manager::slotActiveCheck),
                    "Fresh slots must be released even when no pipeline consumes them");
        } finally {
            manager.releaseResources(jobId, fresh).join();
        }
    }

    @Test
    void testRestoreReusesActiveSlotsWhenNoFreeFixedSlotsRemain() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-resource").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);

        JobMaster restored = newJobMaster(jobId, jobImmutableInformationData);
        restored.init(System.currentTimeMillis(), true);

        try {
            Assertions.assertTrue(restored.preApplyResources());
            // The runner rejected the handoff. Its rollback must not consume takeover rights.
            restored.releaseInitialGrants();
            Assertions.assertTrue(
                    restored.preApplyResources(),
                    "A rejected dispatch must be able to retry with the same live slots");
            restored.acceptInitialGrants();
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePersistedSlots(resourceManager, original, jobId);
        }
    }

    @Test
    void testRestoreDoesNotRequestSlotForFinishedTaskGroup() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-finished-task").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        SubPlan pipeline = original.getPhysicalPlan().getPipelineList().get(0);
        TaskGroupLocation finished = pipeline.getPhysicalVertexList().get(0).getTaskGroupLocation();
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlots =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        Map<TaskGroupLocation, SlotProfile> runningSlots =
                ownedSlots.get(pipeline.getPipelineLocation());
        SlotProfile finishedSlot = runningSlots.remove(finished);
        ownedSlots.set(pipeline.getPipelineLocation(), runningSlots);
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.set(jobId, JobStatus.RUNNING);
        states.set(pipeline.getPipelineLocation(), PipelineStatus.RUNNING);
        runningSlots.keySet().forEach(location -> states.set(location, ExecutionState.RUNNING));
        states.set(finished, ExecutionState.FINISHED);
        resourceManager.releaseResource(jobId, finishedSlot).join();

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);
        try {
            JobMaster restored = newJobMaster(jobId, jobData);
            restored.init(System.currentTimeMillis(), true);

            Assertions.assertTrue(
                    restored.preApplyResources(),
                    "The finished task group must not prevent reusing the still-owned slots");
            var futures = restored.getPhysicalPlan().getPreApplyResourceFutures();
            Assertions.assertEquals(runningSlots.keySet(), futures.keySet());
            runningSlots.forEach(
                    (location, slot) ->
                            Assertions.assertEquals(slot, futures.get(location).join()));
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePersistedSlots(resourceManager, original, jobId);
        }
    }

    @Test
    void testSubPlanRestoreClearsFailoverSlotReuseFlag() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-sub-plan").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);
        JobMaster restored = newJobMaster(jobId, jobImmutableInformationData);
        restored.init(System.currentTimeMillis(), true);
        SubPlan subPlan = restored.getPhysicalPlan().getPipelineList().get(0);

        try {
            Assertions.assertTrue(restored.preApplyResources(subPlan));
            Assertions.assertFalse(
                    ReflectionUtils.getField(restored, "masterFailoverRestore")
                            .map(Boolean.class::cast)
                            .orElseThrow(IllegalStateException::new));
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePersistedSlots(resourceManager, original, jobId);
        }
    }

    @Test
    void leaseRequiresTheOriginalWorkerRunExecutionAndPhase() throws Exception {
        long id = instance.getFlakeIdGenerator("lease-identity").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        var run = new JobRunIdentity(1L, UUID.randomUUID());
        master.init(run, false);
        var plan = master.getPhysicalPlan().getPipelineList().get(0);
        var tasks = plan.getPhysicalVertexList();
        var vertex = Mockito.spy(tasks.get(0));
        tasks.set(0, vertex);
        var group = vertex.getTaskGroupLocation();
        var worker = instance.getCluster().getLocalMember();
        var member = worker.getUuid();
        var sequence = SlotProfile.newAllocationSequence(member);
        var slot = new SlotProfile(worker.getAddress(), 0, null, sequence);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> assignments =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        try {
            assignments.set(plan.getPipelineLocation(), new HashMap<>(Map.of(group, slot)));
            Mockito.doReturn(32L).when(vertex).currentDeploymentId();
            Mockito.doReturn(ExecutionState.RUNNING).when(vertex).getExecutionState();
            var active = new OwnershipClaim(group, sequence, 32L, run, member, false);
            var retained = active.forCallback();
            var requests =
                    List.of(
                            active,
                            retained,
                            new OwnershipClaim(group, sequence, 31L, run, member, false),
                            new OwnershipClaim(
                                    group,
                                    sequence,
                                    32L,
                                    new JobRunIdentity(1L, UUID.randomUUID()),
                                    member,
                                    false),
                            new OwnershipClaim(group, sequence, 32L, run, UUID.randomUUID(), false),
                            new OwnershipClaim(
                                    group,
                                    SlotProfile.newAllocationSequence(member),
                                    32L,
                                    run,
                                    member,
                                    false));
            Assertions.assertEquals(
                    Map.of(active, OWNED, retained, RETRYABLE),
                    master.checkTaskGroupOwnership(
                            plan.getPipelineId(), requests, worker.getAddress()));
            Mockito.doReturn(ExecutionState.FINISHED).when(vertex).getExecutionState();
            Assertions.assertEquals(
                    Map.of(retained, OWNED),
                    master.checkTaskGroupOwnership(
                            plan.getPipelineId(), requests, worker.getAddress()));
            Mockito.doReturn(33L).when(vertex).currentDeploymentId();
            Assertions.assertTrue(
                    master.checkTaskGroupOwnership(
                                    plan.getPipelineId(), requests, worker.getAddress())
                            .isEmpty());
        } finally {
            assignments.delete(plan.getPipelineLocation());
            master.interrupt();
        }
    }

    /** Accepting the old terminal report must not release the replacement allocation. */
    @Test
    void acceptedTerminalReportCanOnlyReleaseItsOriginalGrant() throws Exception {
        long id = instance.getFlakeIdGenerator("master-late-release").newId();
        ResourceManager resources =
                server.awaitCoordinatorService(TimeUnit.SECONDS.toMillis(30)).getResourceManager();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(master.preApplyResources());
        persistPreAppliedSlots(master);
        SubPlan pipeline = master.getPhysicalPlan().getPipelineList().get(0);
        List<PhysicalVertex> tasks = pipeline.getPhysicalVertexList();
        PhysicalVertex task = Mockito.spy(tasks.get(0));
        tasks.set(0, task);
        TaskGroupLocation location = task.getTaskGroupLocation();
        SlotProfile original = master.getOwnedSlotProfiles(location);
        List<SlotProfile> blockers = occupyRemainingSlots(resources, id + 1);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> assignments =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        TaskExecutionState report =
                new TaskExecutionState(location, ExecutionState.FAILED, "retry", 1L);
        try {
            // The completion callback can reassign the very same slot before returning.
            Mockito.doAnswer(
                            call -> {
                                resources.releaseResource(id, original).join();
                                SlotProfile next =
                                        resources
                                                .applyResource(id, new ResourceProfile(), null)
                                                .get();
                                Map<TaskGroupLocation, SlotProfile> slots =
                                        assignments.get(pipeline.getPipelineLocation());
                                slots.put(location, next);
                                assignments.put(pipeline.getPipelineLocation(), slots);
                                return true;
                            })
                    .when(task)
                    .updateStateByExecutionService(report);
            master.updateTaskExecutionState(report);
            SlotProfile replacement = master.getOwnedSlotProfiles(location);
            Assertions.assertEquals(original.getSlotID(), replacement.getSlotID());
            Assertions.assertNotEquals(original.getSequence(), replacement.getSequence());
            Assertions.assertTrue(
                    resources.slotActiveCheck(replacement),
                    "Late release of A revoked the replacement slot of B");
        } finally {
            resources.releaseResources(id + 1, blockers).join();
            releasePersistedSlotsExcept(resources, master, id, original);
            master.interrupt();
        }
    }

    @Test
    void testRestoreRejectsSlotReassignedWithinSameJob() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-same-job-reassignment").newId();
        // The single node in this class's @BeforeAll becomes the master, but
        // CoordinatorService finishes its own init asynchronously afterwards.
        // getCoordinatorService() only retries for ~1.5s (SeaTunnelServer's own
        // 3 x 500ms budget) before giving up with a retryable exception; on a
        // loaded machine that window is not always enough. This test runs
        // first often enough to have hit that race locally, so it waits out
        // the same activation awaitCoordinatorService() already exists for.
        ResourceManager resourceManager =
                server.awaitCoordinatorService(TimeUnit.SECONDS.toMillis(30)).getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        SlotProfile staleSlot = getFirstPersistedSlot(original);
        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);
        resourceManager.releaseResource(jobId, staleSlot).join();
        SlotProfile reassignedSlot =
                resourceManager.applyResource(jobId, new ResourceProfile(), null).get();
        Assertions.assertEquals(staleSlot.getWorker(), reassignedSlot.getWorker());
        Assertions.assertEquals(staleSlot.getSlotID(), reassignedSlot.getSlotID());
        Assertions.assertNotEquals(staleSlot.getSequence(), reassignedSlot.getSequence());

        JobMaster restored = newJobMaster(jobId, jobImmutableInformationData);
        restored.init(System.currentTimeMillis(), true);

        try {
            Assertions.assertFalse(restored.preApplyResources());
            Assertions.assertFalse(resourceManager.slotActiveCheck(staleSlot));
            Assertions.assertTrue(resourceManager.slotActiveCheck(reassignedSlot));
            resourceManager.releaseResource(jobId, staleSlot).join();
            Assertions.assertTrue(resourceManager.slotActiveCheck(reassignedSlot));
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            resourceManager.releaseResource(jobId, reassignedSlot).join();
            releasePersistedSlotsExcept(resourceManager, original, jobId, staleSlot);
        }
    }

    private Data createJobImmutableInformationData(long jobId) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        "stream_fake_to_inmemory_with_sleep.conf",
                        "master_failover_restore",
                        jobId);
        JobImmutableInformation jobImmutableInformation =
                new JobImmutableInformation(
                        jobId,
                        "Test",
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        return nodeEngine.getSerializationService().toData(jobImmutableInformation);
    }

    private JobMaster newJobMaster(long jobId, Data jobImmutableInformationData) {
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap("runningJobState");
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap("stateTimestamps");
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");

        return new JobMaster(
                jobId,
                jobImmutableInformationData,
                nodeEngine,
                ForkJoinPool.commonPool(),
                server.getCoordinatorService().getResourceManager(),
                server.getCoordinatorService().getJobHistoryService(),
                runningJobStateIMap,
                runningJobStateTimestampsIMap,
                ownedSlotProfilesIMap,
                nodeEngine.getHazelcastInstance().getMap("runningJobInfo"),
                loadSeaTunnelConfig().getEngineConfig(),
                server);
    }

    private void persistPreAppliedSlots(JobMaster jobMaster) {
        for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
            Map<TaskGroupLocation, SlotProfile> slotProfiles = new HashMap<>();
            for (PhysicalVertex coordinator : subPlan.getCoordinatorVertexList()) {
                addPreAppliedSlot(jobMaster, slotProfiles, coordinator);
            }
            for (PhysicalVertex task : subPlan.getPhysicalVertexList()) {
                addPreAppliedSlot(jobMaster, slotProfiles, task);
            }
            jobMaster.setOwnedSlotProfiles(subPlan.getPipelineLocation(), slotProfiles);
        }
    }

    private void addPreAppliedSlot(
            JobMaster jobMaster,
            Map<TaskGroupLocation, SlotProfile> slotProfiles,
            PhysicalVertex vertex) {
        TaskGroupLocation location = vertex.getTaskGroupLocation();
        slotProfiles.put(
                location,
                jobMaster.getPhysicalPlan().getPreApplyResourceFutures().get(location).join());
    }

    /** Returns one persisted assignment that can be released and reassigned during the test. */
    private SlotProfile getFirstPersistedSlot(JobMaster jobMaster) {
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
            Map<TaskGroupLocation, SlotProfile> slotProfiles =
                    ownedSlotProfilesIMap.get(subPlan.getPipelineLocation());
            if (slotProfiles != null && !slotProfiles.isEmpty()) {
                return slotProfiles.values().iterator().next();
            }
        }
        throw new IllegalStateException("No pre-applied slot was persisted for the test job");
    }

    /**
     * Occupies every actual remaining fixed slot and verifies exhaustion through the worker
     * allocation result. The resource manager cache can briefly retain stale free-slot entries
     * after asynchronous allocations, so it is not a reliable exhaustion assertion here.
     */
    private List<SlotProfile> occupyRemainingSlots(ResourceManager resourceManager, long jobId)
            throws Exception {
        List<SlotProfile> blockerSlots = new ArrayList<>();
        for (int index = 0; index < SLOT_NUM; index++) {
            try {
                blockerSlots.add(
                        resourceManager.applyResource(jobId, new ResourceProfile(), null).get());
            } catch (ExecutionException exception) {
                if (exception.getCause() instanceof NoEnoughResourceException) {
                    return blockerSlots;
                }
                throw exception;
            }
        }
        throw new AssertionError("Expected fixed-slot allocation to be exhausted");
    }

    private void releasePersistedSlots(
            ResourceManager resourceManager, JobMaster jobMaster, long jobId) {
        releasePersistedSlotsExcept(resourceManager, jobMaster, jobId, null);
    }

    /** Releases persisted test slots except a profile whose stale release must remain rejected. */
    private void releasePersistedSlotsExcept(
            ResourceManager resourceManager,
            JobMaster jobMaster,
            long jobId,
            SlotProfile excludedSlot) {
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        List<SlotProfile> persistedSlots = new ArrayList<>();
        for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
            Map<TaskGroupLocation, SlotProfile> slotProfiles =
                    ownedSlotProfilesIMap.remove(subPlan.getPipelineLocation());
            if (slotProfiles != null) {
                slotProfiles.values().stream()
                        .filter(slotProfile -> !slotProfile.equals(excludedSlot))
                        .forEach(persistedSlots::add);
            }
        }
        if (!persistedSlots.isEmpty()) {
            resourceManager.releaseResources(jobId, persistedSlots).join();
        }
    }

    @Test
    void releaseMatchesTheSameAssignmentsAfterHazelcastRoundTrip() throws Exception {
        long id = instance.getFlakeIdGenerator("release-order").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(System.currentTimeMillis(), false);
        var pipeline = master.getPhysicalPlan().getPipelineList().get(0);
        var key = pipeline.getPipelineLocation();
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> owners =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        var resources = master.getResourceManager();
        var first = resources.applyResource(id, new ResourceProfile(), null).get();
        var second = resources.applyResource(id, new ResourceProfile(), null).get();
        try {
            var released = new CompletableFuture<Void>();
            released.complete(null);
            var worker = Mockito.mock(ResourceManager.class);
            Mockito.when(worker.releaseResources(Mockito.eq(id), Mockito.anyList()))
                    .thenReturn(released);
            ReflectionUtils.setField(master, "resourceManager", worker);
            // Vary the hash buckets. Hazelcast can rebuild an equal map in a different order.
            for (long i = 0; i < 16; i++) {
                var slots = new HashMap<TaskGroupLocation, SlotProfile>();
                slots.put(new TaskGroupLocation(id, key.getPipelineId(), i), first);
                slots.put(new TaskGroupLocation(id, key.getPipelineId(), i + 5), second);
                owners.put(key, slots);
                Assertions.assertEquals(slots, owners.get(key));
                master.releasePipelineResource(pipeline);
                Assertions.assertFalse(owners.containsKey(key), slots::toString);
            }
        } finally {
            owners.remove(key);
            ReflectionUtils.setField(master, "resourceManager", resources);
            resources.releaseResources(id, List.of(first, second)).join();
            master.interrupt();
        }
    }

    @Test
    void lateReleaseCannotEraseReplacementAllocation() throws Exception {
        long id = instance.getFlakeIdGenerator("late-release").newId();
        var data = createJobImmutableInformationData(id);
        JobMaster old = newJobMaster(id, data);
        JobMaster successor = newJobMaster(id, data);
        old.init(System.currentTimeMillis(), false);
        var resources = old.getResourceManager();
        var pipeline = old.getPhysicalPlan().getPipelineList().get(0);
        var key = pipeline.getPipelineLocation();
        var location = pipeline.getPhysicalVertexList().get(0).getTaskGroupLocation();
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> owners =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        var a = resources.applyResource(id, new ResourceProfile(), null).get();
        var b = resources.applyResource(id, new ResourceProfile(), null).get();
        try {
            old.setOwnedSlotProfiles(key, new HashMap<>(Map.of(location, a)));
            ResourceManager delayed = Mockito.mock(ResourceManager.class);
            ReflectionUtils.setField(old, "resourceManager", delayed);
            Mockito.when(delayed.releaseResources(Mockito.eq(id), Mockito.anyList()))
                    .thenAnswer(
                            call -> {
                                var released = resources.releaseResources(id, call.getArgument(1));
                                released.join();
                                successor.setOwnedSlotProfiles(
                                        key, new HashMap<>(Map.of(location, b)));
                                return released;
                            });
            old.releasePipelineResource(pipeline);
            Mockito.verify(delayed).releaseResources(id, List.of(a));
            // Repeat after the old runner lost authority. Even a fresh read of B must
            // never result in a release request from that runner.
            old.interrupt();
            old.releasePipelineResource(pipeline);
            Mockito.verify(delayed, Mockito.never()).releaseResources(id, List.of(b));
            Assertions.assertEquals(Map.of(location, b), owners.get(key));
            Assertions.assertTrue(resources.slotActiveCheck(b));
        } finally {
            owners.remove(key);
            ReflectionUtils.setField(old, "resourceManager", resources);
            if (resources.slotActiveCheck(a)) {
                resources.releaseResources(id, List.of(a)).join();
            }
            resources.releaseResources(id, List.of(b)).join();
            old.interrupt();
        }
    }
}
