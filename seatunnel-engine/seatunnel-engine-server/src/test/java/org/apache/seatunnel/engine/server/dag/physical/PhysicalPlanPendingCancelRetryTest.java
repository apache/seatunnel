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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineExecutionState;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import com.hazelcast.map.IMap;

import java.util.Collections;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Covers the pending cancel/stop path when the retained worker execution outlives the first
 * termination budget.
 *
 * <p>{@link PhysicalPlan#cancelJob()} and {@link PhysicalPlan#stopJob()} may only publish {@link
 * JobStatus#CANCELED} and release the slots of a recovered pending job once its retained worker
 * execution is confirmed terminated. When the first budget expires the plan has to keep the job in
 * {@link JobStatus#CANCELING}, keep owning the slots, re-send the cancel and retry the reclamation
 * until the execution is quiescent. These tests pin that contract: the first attempt reports a
 * still-running execution, and only the scheduled retry observes termination and releases the
 * pipeline resource, which is what makes the slots available to a replacement job.
 */
class PhysicalPlanPendingCancelRetryTest {

    private static final long JOB_ID = 7L;

    /** The retry sleeps for its own interval before it polls again, so the wait is generous. */
    private static final long RETRY_TIMEOUT_SECONDS = 30L;

    private ExecutorService executor;

    private AtomicReference<JobStatus> jobState;

    private IMap<Object, Object> runningJobStateIMap;

    private IMap<Object, Long[]> runningJobStateTimestampsIMap;

    private SubPlan pipeline;

    private PhysicalVertex vertex;

    private JobMaster jobMaster;

    private PassiveCompletableFuture<JobResult> jobEndFuture;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        executor = Executors.newSingleThreadExecutor(r -> new Thread(r, "pending-cancel-retry"));
        jobState = new AtomicReference<>(JobStatus.PENDING);

        // The state map is the plan's only source of truth for the job status, so the mock has to
        // behave like the real map: set() publishes, get() reads back what was published.
        runningJobStateIMap = mock(IMap.class);
        when(runningJobStateIMap.get(JOB_ID)).thenAnswer(invocation -> jobState.get());
        doAnswer(
                        invocation -> {
                            jobState.set(invocation.getArgument(1));
                            return null;
                        })
                .when(runningJobStateIMap)
                .set(eq(JOB_ID), any());

        runningJobStateTimestampsIMap = mock(IMap.class);
        when(runningJobStateTimestampsIMap.get(JOB_ID))
                .thenAnswer(invocation -> new Long[JobStatus.values().length]);

        // A pending job that a master switch rebuilt still owns deployed task groups, so the plan
        // must take the reclamation branch instead of publishing CANCELED directly.
        vertex = mock(PhysicalVertex.class);
        pipeline = mock(SubPlan.class);
        when(pipeline.getPipelineState()).thenReturn(PipelineStatus.RUNNING);
        when(pipeline.getCoordinatorVertexList()).thenReturn(Collections.singletonList(vertex));
        when(pipeline.getPhysicalVertexList()).thenReturn(Collections.emptyList());
        // Never completes, so the pipeline end callback cannot move the job state on its own.
        when(pipeline.initStateFuture())
                .thenReturn(new PassiveCompletableFuture<PipelineExecutionState>());

        jobMaster = mock(JobMaster.class);
        when(jobMaster.getExecutorService()).thenReturn(executor);
        when(jobMaster.releasePipelineResource(any())).thenReturn(true);
    }

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
    }

    @Test
    void shouldRejectRetryAuthorizedBeforeSavepoint() {
        PhysicalPlan plan = newPlan();
        jobState.set(JobStatus.RUNNING);
        Assertions.assertTrue(plan.tryRestorePipeline(() -> true));

        plan.savepointJob();

        Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, jobState.get());
        Assertions.assertFalse(
                plan.tryRestorePipeline(
                        () -> {
                            jobMaster.preApplyResources(pipeline);
                            return true;
                        }));
        verify(jobMaster, never()).preApplyResources(pipeline);
    }

    @Test
    void shouldKeepTheCancelOwnedWhenTheBudgetExpiresAndReleaseOnRetry() {
        PhysicalPlan plan = newPlan();
        // The retained worker execution is still active when the first budget expires, and the
        // retry observes that it terminated.
        when(vertex.awaitExecutionTerminated(anyLong(), anyLong())).thenReturn(false, true);

        plan.cancelJob();

        Assertions.assertEquals(
                JobStatus.CANCELING,
                jobState.get(),
                "a cancel that could not confirm termination must stay owned instead of reporting CANCELED");
        Mockito.verify(jobMaster, never()).releasePipelineResource(any());
        Mockito.verify(pipeline, never()).renewCancelRequestsOfRetainedTasks();

        assertReleasedAfterRetry(plan, pipeline);
    }

    @Test
    void shouldKeepTheStopOwnedWhenAConfirmedTerminationStillFailsToReleaseTheSlot() {
        PhysicalPlan plan = newPlan();
        when(vertex.awaitExecutionTerminated(anyLong(), anyLong())).thenReturn(true);
        when(jobMaster.releasePipelineResource(pipeline)).thenReturn(false, true);

        plan.stopJob();

        Assertions.assertEquals(
                JobStatus.CANCELING,
                jobState.get(),
                "a failed slot release must keep the stop owned instead of publishing CANCELED");
        Mockito.verify(jobMaster, times(1)).releasePipelineResource(pipeline);

        await().atMost(RETRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        jobState.get(),
                                        "the retry must finish the stop only after release is confirmed"));
        verify(jobMaster, times(2)).releasePipelineResource(pipeline);
        await().atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> Assertions.assertTrue(jobEndFuture.isDone()));
    }

    @Test
    void shouldKeepTheStopOwnedWhenTheBudgetExpiresAndReleaseOnRetry() {
        PhysicalPlan plan = newPlan();
        when(vertex.awaitExecutionTerminated(anyLong(), anyLong())).thenReturn(false, true);

        plan.stopJob();

        Assertions.assertEquals(
                JobStatus.CANCELING,
                jobState.get(),
                "a stop that could not confirm termination must stay owned instead of reporting CANCELED");
        Mockito.verify(jobMaster, never()).releasePipelineResource(any());

        assertReleasedAfterRetry(plan, pipeline);
    }

    @Test
    void shouldNotReleaseTheSlotsWhileTheExecutionIsStillActive() {
        PhysicalPlan plan = newPlan();
        // Every attempt reports a still-running execution, so the plan must never release.
        when(vertex.awaitExecutionTerminated(anyLong(), anyLong())).thenReturn(false);

        plan.cancelJob();

        // Two retry intervals, so the assertion below also proves the retry keeps re-scheduling
        // itself instead of giving up after the first failed attempt.
        await().during(14, TimeUnit.SECONDS)
                .atMost(RETRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.CANCELING,
                                    jobState.get(),
                                    "a job whose worker execution never terminates must not become terminal");
                            Mockito.verify(jobMaster, never()).releasePipelineResource(any());
                        });
        // The retry re-sends the cancel on every attempt, so a worker that missed the first one
        // still gets asked to stop.
        verify(pipeline, atLeast(2)).renewCancelRequestsOfRetainedTasks();
    }

    @Test
    void shouldResumePersistedCancellationAfterMasterSwitchWithoutAdmissionOrEarlyRelease() {
        PhysicalPlan plan = newPlan(JobStatus.CANCELING);
        when(pipeline.getPipelineState()).thenReturn(PipelineStatus.CANCELING);
        when(vertex.awaitExecutionTerminated(anyLong(), anyLong())).thenReturn(false, true);

        plan.resumeCancellationAfterMasterSwitch();

        await().atMost(5, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.CANCELING,
                                    jobState.get(),
                                    "the rebuilt plan must keep the persisted cancellation while the retained execution is still active");
                            Mockito.verify(jobMaster, never()).releasePipelineResource(any());
                        });
        Mockito.verify(jobMaster, never()).preApplyResources();
        Mockito.verify(jobMaster, never()).preApplyResources(any());
        Mockito.verify(pipeline, never()).restorePipeline();
        Mockito.verify(pipeline, never()).restorePipelineState();
        Mockito.verify(pipeline, never()).startSubPlanStateProcess();

        assertReleasedAfterRetry(plan, pipeline);
    }

    /**
     * Waits for the scheduled retry and asserts that it re-sends the cancel, confirms termination
     * and only then releases the pipeline resource that owns the slots.
     */
    private void assertReleasedAfterRetry(PhysicalPlan plan, SubPlan pipeline) {
        await().atMost(RETRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        jobState.get(),
                                        "the retry must complete the pending cancellation once the worker execution terminated"));

        // forceStop() already published CANCELED on the vertices, so only the retry can still ask
        // the worker to stop; it must do that before it polls again.
        InOrder order = inOrder(pipeline, jobMaster);
        order.verify(pipeline).renewCancelRequestsOfRetainedTasks();
        order.verify(jobMaster).releasePipelineResource(pipeline);
        verify(jobMaster, times(1)).releasePipelineResource(pipeline);

        Assertions.assertTrue(
                jobEndFuture.isDone(),
                "the job end future must complete once the slots were released");
    }

    private PhysicalPlan newPlan() {
        return newPlan(JobStatus.PENDING);
    }

    private PhysicalPlan newPlan(JobStatus initialState) {
        JobImmutableInformation jobImmutableInformation = mock(JobImmutableInformation.class);
        when(jobImmutableInformation.getJobId()).thenReturn(JOB_ID);
        when(jobImmutableInformation.getJobConfig()).thenReturn(new JobConfig());

        jobState.set(initialState);
        PhysicalPlan plan =
                new PhysicalPlan(
                        Collections.singletonList(pipeline),
                        executor,
                        jobImmutableInformation,
                        System.currentTimeMillis(),
                        runningJobStateIMap,
                        runningJobStateTimestampsIMap);
        plan.setJobMaster(jobMaster);
        jobEndFuture = plan.initStateFuture();
        Assertions.assertEquals(initialState, plan.getJobStatus());
        return plan;
    }
}
