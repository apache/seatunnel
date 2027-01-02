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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStateEvent;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineExecutionState;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import com.hazelcast.map.IMap;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;

@Slf4j
public class PhysicalPlan {

    private final List<SubPlan> pipelineList;

    private final AtomicInteger finishedPipelineNum = new AtomicInteger(0);

    private final AtomicInteger canceledPipelineNum = new AtomicInteger(0);

    private final AtomicInteger failedPipelineNum = new AtomicInteger(0);

    private final JobImmutableInformation jobImmutableInformation;

    private final IMap<Object, Object> runningJobStateIMap;

    /**
     * Timestamps (in milliseconds) as returned by {@code System.currentTimeMillis()} when the
     * execution graph transitioned into a certain state. The index into this array is the ordinal
     * of the enum value, i.e. the timestamp when the graph went into state "RUNNING" is at {@code
     * stateTimestamps[RUNNING.ordinal()]}.
     */
    private final IMap<Object, Long[]> runningJobStateTimestampsIMap;

    /** when job status turn to end, complete this future. */
    private CompletableFuture<JobResult> jobEndFuture;

    /** The error throw by subPlan, should be set when subPlan throw error. */
    private final AtomicReference<String> errorBySubPlan = new AtomicReference<>();

    private final String jobFullName;

    private final long jobId;

    private JobMaster jobMaster;

    private EngineConfig engineConfig;

    /**
     * Pre-applied slot futures for this job, keyed by task group.
     *
     * <p>Concurrent by contract. {@code stateProcess()} is synchronized per {@link SubPlan}, but
     * each pipeline is a different {@code SubPlan} instance, so two pipelines of the same job can
     * restore at the same time and replace their own entries from their own threads, while {@link
     * ResourceUtils} reads an entry for a third pipeline and {@code PendingDiagnosticsCollector}
     * copies the whole map from a REST thread.
     *
     * <p>The keys are installed once, by the whole-job pre-apply before the job runs, and nothing
     * removes them, so a restoring pipeline only ever replaces values. That makes the hazard here
     * <em>visibility</em>, not structure: an unsynchronized {@code HashMap} gives a reader on
     * another thread no happens-before guarantee, so it may still observe the future a restore has
     * already replaced. That stale future carries the slot profile the restore released, so the
     * pipeline can be handed a slot that is no longer held.
     */
    private Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyResourceFutures =
            new ConcurrentHashMap<>();

    /** Whether we make the job end when pipeline turn to end state. */
    private boolean makeJobEndWhenPipelineEnded = true;

    private volatile boolean isRunning = false;

    public PhysicalPlan(
            @NonNull List<SubPlan> pipelineList,
            @NonNull ExecutorService executorService,
            @NonNull JobImmutableInformation jobImmutableInformation,
            long initializationTimestamp,
            @NonNull IMap<Object, Object> runningJobStateIMap,
            @NonNull IMap runningJobStateTimestampsIMap) {
        this.jobImmutableInformation = jobImmutableInformation;
        this.jobId = jobImmutableInformation.getJobId();
        Long[] stateTimestamps = new Long[JobStatus.values().length];
        if (runningJobStateTimestampsIMap.get(jobId) == null) {
            stateTimestamps[JobStatus.INITIALIZING.ordinal()] = initializationTimestamp;
            runningJobStateTimestampsIMap.put(jobId, stateTimestamps);
        }

        if (runningJobStateIMap.get(jobId) == null) {
            // We must update runningJobStateTimestampsIMap first and then can update
            // runningJobStateIMap.
            // Because if a new Master Node become active, we can recover ExecutionState and
            // PipelineState and JobStatus
            // from TaskExecutionService. But we can not recover stateTimestamps.
            stateTimestamps[JobStatus.CREATED.ordinal()] = System.currentTimeMillis();
            runningJobStateTimestampsIMap.put(jobId, stateTimestamps);

            runningJobStateIMap.put(jobId, JobStatus.CREATED);
        }

        this.pipelineList = pipelineList;
        if (pipelineList.isEmpty()) {
            throw new UnknownPhysicalPlanException(
                    "The physical plan didn't have any can execute pipeline");
        }
        this.jobFullName =
                String.format(
                        "Job %s (%s)",
                        jobImmutableInformation.getJobConfig().getName(),
                        jobImmutableInformation.getJobId());

        this.runningJobStateIMap = runningJobStateIMap;
        this.runningJobStateTimestampsIMap = runningJobStateTimestampsIMap;
    }

    public void setJobMaster(JobMaster jobMaster) {
        this.jobMaster = jobMaster;
        pipelineList.forEach(pipeline -> pipeline.setJobMaster(jobMaster));
        this.engineConfig = jobMaster.getEngineConfig();
    }

    public PassiveCompletableFuture<JobResult> initStateFuture() {
        jobEndFuture = new CompletableFuture<>();
        pipelineList.forEach(this::addPipelineEndCallback);
        return new PassiveCompletableFuture<>(jobEndFuture);
    }

    public void addPipelineEndCallback(SubPlan subPlan) {
        PassiveCompletableFuture<PipelineExecutionState> future = subPlan.initStateFuture();
        future.thenAcceptAsync(
                pipelineState -> {
                    try {
                        log.info(
                                "{} future complete with state {}",
                                subPlan.getPipelineFullName(),
                                pipelineState.getPipelineStatus());
                        if (PipelineStatus.CANCELED.equals(pipelineState.getPipelineStatus())) {
                            canceledPipelineNum.incrementAndGet();
                        } else if (PipelineStatus.FAILED.equals(
                                pipelineState.getPipelineStatus())) {
                            failedPipelineNum.incrementAndGet();
                            errorBySubPlan.compareAndSet(null, pipelineState.getThrowableMsg());
                            if (makeJobEndWhenPipelineEnded) {
                                log.info(
                                        String.format(
                                                "cancel job %s because makeJobEndWhenPipelineEnded is true",
                                                jobFullName));
                                updateJobState(JobStatus.FAILING);
                            }
                        }

                        if (finishedPipelineNum.incrementAndGet() == this.pipelineList.size()) {
                            JobStatus jobStatus;
                            if (failedPipelineNum.get() > 0) {
                                jobStatus = JobStatus.FAILED;
                                updateJobState(jobStatus);
                            } else if (canceledPipelineNum.get() > 0) {
                                jobStatus = JobStatus.CANCELED;
                                updateJobState(jobStatus);
                            } else {
                                if (this.getJobStatus() == JobStatus.DOING_SAVEPOINT) {
                                    jobStatus = JobStatus.SAVEPOINT_DONE;
                                } else {
                                    jobStatus = JobStatus.FINISHED;
                                }
                                updateJobState(jobStatus);
                            }
                        }
                    } catch (Throwable e) {
                        // Because only cancelJob or releasePipelineResource can throw exception, so
                        // we only output log here
                        log.error(ExceptionUtils.getMessage(e));
                    }
                },
                jobMaster.getExecutorService());
    }

    // No-op by default: the seam below is only ever replaced by an integration test that needs to
    // park a cancellation at the pending/dispatch boundary instead of guessing the interleaving
    // from a fixed sleep. It must never be set from production code, and a test must reset it to
    // the no-op.
    private static final LongConsumer NOOP_CANCEL_JOB_ENTRY_TEST_HOOK = jobId -> {};

    private static volatile LongConsumer cancelJobEntryTestHook = NOOP_CANCEL_JOB_ENTRY_TEST_HOOK;

    /**
     * Installs a test-only seam that runs on the cancellation thread at the entry of {@link
     * #cancelJob()}, before the plan monitor is acquired and before the pending/active decision is
     * taken.
     *
     * <p>This exists because the interleaving cannot be observed from outside: a cancellation that
     * arrives while the job is still {@code PENDING} may race the dispatch's terminal-state check
     * under the plan monitor, and an external test that only sleeps cannot hold the cancellation at
     * that boundary. A test installs a hook here to signal that the boundary is reached and to hold
     * the cancellation until the dispatch has won the monitor. Production never installs a hook, so
     * the call is a no-op and the cancellation behavior is unchanged.
     */
    @VisibleForTesting
    public static void setCancelJobEntryTestHook(LongConsumer hook) {
        cancelJobEntryTestHook = Objects.isNull(hook) ? NOOP_CANCEL_JOB_ENTRY_TEST_HOOK : hook;
    }

    public void cancelJob() {
        // No-op unless a test installed a seam: see setCancelJobEntryTestHook.
        cancelJobEntryTestHook.accept(jobId);
        boolean directCanceled = false;
        // The pending/active decision must be taken under the plan monitor, the same monitor the
        // dispatch's terminal-state check in JobMaster#run holds. A decision taken from an
        // unlocked read races the dispatch: the cancellation reads PENDING, the dispatch acquires
        // this monitor, starts the pipelines, and only then does the cancellation publish the
        // direct-CANCELED transition - which stops job processing without ever requesting the
        // pipeline tasks' cancellation, so the started pipelines and their slots survive under a
        // terminal job. Under the monitor the decision reads the authoritative state: either the
        // cancellation wins the boundary (the job is still PENDING, the direct transition is
        // correct and the dispatch's terminal check releases the pre-applied resources), or the
        // dispatch wins (the pipelines are started and the CANCELING flow cancels them).
        synchronized (this) {
            JobStatus jobStatus = (JobStatus) runningJobStateIMap.get(jobId);
            if (jobStatus == null) {
                log.warn("{} current state is null, skip cancel", jobFullName);
                return;
            }
            if (jobStatus.isEndState()) {
                log.warn(
                        String.format(
                                "%s is in end state %s, can not be cancel",
                                jobFullName, jobStatus));
                return;
            }
            if (jobStatus.ordinal() <= JobStatus.PENDING.ordinal()) {
                // Tasks with the status 'INITIALIZING', 'CREATED', 'PENDING' need to be set
                // directly to the 'CANCELLED' state because it has not yet started running
                updateJobState(JobStatus.CANCELED);
                directCanceled = true;
            } else {
                updateJobState(JobStatus.CANCELING);
            }
        }
        if (directCanceled) {
            // Completed outside the monitor: the end future's callbacks run pipeline completion
            // handling that must not execute while the plan monitor is held.
            jobEndFuture.complete(new JobResult(JobStatus.CANCELED));
        }
    }

    public void savepointJob() {
        JobStatus jobStatus = getJobStatus();
        if (jobStatus.isEndState()) {
            log.warn(
                    String.format(
                            "%s is in end state %s, can not do savepoint", jobFullName, jobStatus));
            return;
        }
        updateJobState(JobStatus.DOING_SAVEPOINT);
    }

    /**
     * Stop every pipeline after a savepoint failure while the job is in {@link
     * JobStatus#DOING_SAVEPOINT}.
     *
     * <p>Some pipelines may already have completed the savepoint and stopped when another pipeline
     * fails. Reverting only the global job state to {@link JobStatus#RUNNING} would leave those
     * completed pipelines stopped while the job appears to be running. The same fallback used by a
     * stop request during {@code DOING_SAVEPOINT} finishes completed pipelines and force-stops the
     * rest so the job reaches one terminal state.
     */
    public synchronized void savepointFailed() {
        if (getJobStatus() == JobStatus.DOING_SAVEPOINT) {
            log.warn(
                    "{} savepoint failed, stop all pipelines with checkpoint fallback",
                    jobFullName);
            stopJob();
        }
    }

    public void stopJob() {
        boolean directCanceled = false;
        boolean savepointFallback = false;
        // The same monitor discipline as cancelJob: the pending/active/savepoint decision is taken
        // under the plan monitor so it cannot be based on a state the dispatch has already replaced
        // with started pipelines. The pipeline actions themselves stay outside the monitor.
        synchronized (this) {
            JobStatus jobStatus = (JobStatus) runningJobStateIMap.get(jobId);
            if (jobStatus == null) {
                log.warn("{} current state is null, skip stop", jobFullName);
                return;
            }
            if (jobStatus.isEndState()) {
                log.warn("{} is in end state {}, can not be stop", jobFullName, jobStatus);
                return;
            }
            if (jobStatus.ordinal() <= JobStatus.PENDING.ordinal()) {
                // Tasks with the status 'INITIALIZING', 'CREATED', 'PENDING' need to be set
                // directly to the 'CANCELLED' state because it has not yet started running
                updateJobState(JobStatus.CANCELED);
                directCanceled = true;
            } else if (jobStatus == JobStatus.DOING_SAVEPOINT) {
                savepointFallback = true;
            } else {
                updateJobState(JobStatus.CANCELING);
            }
        }
        if (directCanceled) {
            completeJobEndFuture(new JobResult(JobStatus.CANCELED, null));
        } else if (savepointFallback) {
            this.pipelineList.forEach(SubPlan::stopPipelineWithCheckpointFallback);
        } else {
            this.pipelineList.forEach(SubPlan::forceStopPipeline);
        }
    }

    public List<SubPlan> getPipelineList() {
        return pipelineList;
    }

    private void updateStateInfo(JobStatus current, JobStatus targetState) throws Exception {
        RetryUtils.retryWithException(
                () -> {
                    updateStateTimestamps(targetState);
                    if (runningJobStateIMap.get(jobId) != null) {
                        runningJobStateIMap.set(jobId, targetState);
                    }
                    return null;
                },
                new RetryUtils.RetryMaterial(
                        Constant.OPERATION_RETRY_TIME,
                        true,
                        ExceptionUtil::isOperationNeedRetryException,
                        Constant.OPERATION_RETRY_SLEEP));
        log.info(
                String.format("%s turned from state %s to %s.", jobFullName, current, targetState));
    }

    private void updateStateTimestamps(@NonNull JobStatus targetState) {
        // we must update runningJobStateTimestampsIMap first and then can update
        // runningJobStateIMap
        Long[] stateTimestamps = runningJobStateTimestampsIMap.get(jobId);
        if (stateTimestamps == null) {
            log.warn(
                    "{} state timestamps have already been cleaned, skip persisting transition to {}",
                    jobFullName,
                    targetState);
            return;
        }
        stateTimestamps[targetState.ordinal()] = System.currentTimeMillis();
        runningJobStateTimestampsIMap.set(jobId, stateTimestamps);
    }

    public synchronized Long getStateTimestamp(@NonNull JobStatus jobStatus) {
        Long[] stateTimestamps = runningJobStateTimestampsIMap.get(jobId);
        if (stateTimestamps == null) {
            return null;
        }
        return stateTimestamps[jobStatus.ordinal()];
    }

    public synchronized void updateJobState(@NonNull JobStatus targetState) {
        try {
            JobStatus current = (JobStatus) runningJobStateIMap.get(jobId);
            if (current == null) {
                log.warn(
                        "{} current state is null, skip transition to {}",
                        jobFullName,
                        targetState);
                return;
            }
            log.debug(
                    "Try to update the {} state from {} to {}", jobFullName, current, targetState);

            if (current.equals(targetState)) {
                log.info(
                        "{} current state equals target state: {}, skip", jobFullName, targetState);
                return;
            }

            // consistency check
            if (current.isEndState()) {
                String message = "Job is trying to leave terminal state " + current;
                throw new SeaTunnelEngineException(message);
            }

            // Now do the actual state transition, we must update runningJobStateTimestampsIMap
            // first and then can update runningJobStateIMap
            updateStateInfo(current, targetState);
            reportJobStateEvent(targetState);

            stateProcess();
        } catch (Exception e) {
            log.error(ExceptionUtils.getMessage(e));
            if (!targetState.equals(JobStatus.FAILING)) {
                makeJobFailing(e);
            }
        }
    }

    public JobImmutableInformation getJobImmutableInformation() {
        return jobImmutableInformation;
    }

    public JobStatus getJobStatus() {
        return (JobStatus) runningJobStateIMap.get(jobId);
    }

    public String getJobFullName() {
        return jobFullName;
    }

    public void makeJobFailing(Throwable e) {
        errorBySubPlan.compareAndSet(null, ExceptionUtils.getMessage(e));
        updateJobState(JobStatus.FAILING);
    }

    public synchronized void startJob() {
        isRunning = true;
        log.info("{} state process is start", getJobFullName());
        updateJobState(JobStatus.SCHEDULED);
        stateProcess();
    }

    public void stopJobStateProcess() {
        isRunning = false;
        log.info("{} state process is stop", getJobFullName());
    }

    private synchronized void stateProcess() {
        if (!isRunning) {
            log.warn(String.format("%s state process is stopped", jobFullName));
            return;
        }
        JobStatus jobStatus = getJobStatus();
        switch (jobStatus) {
            case CREATED:
                updateJobState(JobStatus.SCHEDULED);
                break;
            case PENDING:
            case SCHEDULED:
                getPipelineList()
                        .forEach(
                                subPlan -> {
                                    if (PipelineStatus.CREATED.equals(
                                            subPlan.getCurrPipelineStatus())) {
                                        subPlan.startSubPlanStateProcess();
                                    }
                                });
                updateJobState(JobStatus.RUNNING);
                break;
            case RUNNING:
            case DOING_SAVEPOINT:
                break;
            case FAILING:
            case CANCELING:
                jobMaster.neverNeedRestore();
                if (JobStatus.CANCELING.equals(jobStatus)) {
                    // Mark every pipeline as cancel-requested before any cancelPipeline() can
                    // block on checkpoint cancellation: CoordinatorService.makeTasksFailed()
                    // may otherwise complete the remaining RUNNING vertices as FAILED while
                    // the cancel loop has not reached their pipeline yet (#12353).
                    getPipelineList().forEach(SubPlan::markCancelRequested);
                }
                getPipelineList().forEach(SubPlan::cancelPipeline);
                break;
            case FAILED:
            case CANCELED:
            case SAVEPOINT_DONE:
            case FINISHED:
                stopJobStateProcess();
                jobEndFuture.complete(new JobResult(jobStatus, errorBySubPlan.get()));
                break;
            default:
                throw new IllegalArgumentException("Unknown Job State: " + jobStatus);
        }
    }

    private void reportJobStateEvent(JobStatus jobStatus) {
        try {
            if (jobStatus.isEndState()
                    || (this.engineConfig != null
                            && this.engineConfig.isReportNonTerminalJobState())) {
                jobMaster
                        .getCoordinatorService()
                        .getEventProcessor()
                        .process(
                                new JobStateEvent(
                                        jobId,
                                        jobImmutableInformation.getJobConfig().getName(),
                                        jobStatus));
            }
        } catch (Exception e) {
            log.warn("Failed to report job {} state event", jobId, e);
        }
    }

    public void completeJobEndFuture(JobResult jobResult) {
        jobEndFuture.complete(jobResult);
    }

    public Map<TaskGroupLocation, CompletableFuture<SlotProfile>> getPreApplyResourceFutures() {
        return preApplyResourceFutures;
    }

    public void setPreApplyResourceFutures(
            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyResourceFutures) {
        // Copied into a concurrent map rather than stored as handed over.
        // Callers build this locally with a plain HashMap, and a pipeline that
        // restores later merges into whatever map is stored here, from its own
        // thread. Storing the caller's map as-is would silently put a
        // HashMap back in place and undo the concurrency contract above.
        this.preApplyResourceFutures =
                preApplyResourceFutures == null
                        ? new ConcurrentHashMap<>()
                        : new ConcurrentHashMap<>(preApplyResourceFutures);
    }
}
