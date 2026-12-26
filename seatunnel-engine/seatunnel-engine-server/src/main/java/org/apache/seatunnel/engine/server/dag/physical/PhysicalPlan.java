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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;

@Slf4j
public class PhysicalPlan {

    /**
     * How long a normal cancellation of a pending job waits for its retained worker executions to
     * confirm termination before it stops claiming their capacity. The budget is derived from the
     * retry policy used elsewhere ( {@link Constant#OPERATION_RETRY_TIME} attempts spaced by {@link
     * Constant#OPERATION_RETRY_SLEEP} milliseconds), so a cancel request stays bounded while a slow
     * connector still gets time to leave its slot.
     */
    private static final long PENDING_CANCEL_TERMINATION_TIMEOUT_MILLIS =
            (long) Constant.OPERATION_RETRY_TIME * Constant.OPERATION_RETRY_SLEEP;

    /** Delay between two worker termination checks of a cancelled pending job. */
    private static final long PENDING_CANCEL_TERMINATION_POLL_INTERVAL_MILLIS = 200L;

    /**
     * Delay before a pending cancellation retries the reclamation of its retained worker
     * executions. A slow task can outlive the first budget, so the cancellation keeps ownership of
     * its slots and tries again instead of reporting a terminal state it did not reach.
     */
    private static final long PENDING_CANCEL_RECLAIM_RETRY_INTERVAL_MILLIS = 5_000L;

    private final List<SubPlan> pipelineList;

    private final ReentrantReadWriteLock restoreGate = new ReentrantReadWriteLock();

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

    public void cancelJob() {
        JobStatus jobStatus = getJobStatus();
        if (jobStatus.isEndState()) {
            log.warn(
                    String.format(
                            "%s is in end state %s, can not be cancel", jobFullName, jobStatus));
            return;
        }

        if (jobStatus.ordinal() <= JobStatus.PENDING.ordinal()) {
            // A pending job normally has not started running, so it can be set directly to
            // CANCELED. A job restored after a master switch is the exception: it is pending only
            // from the coordinator's point of view while its worker task groups still run, so its
            // reclamation has to be confirmed before the state is published.
            if (!cancelDeployedTasksOfPendingJob()) {
                // The retained worker execution did not confirm termination within the budget.
                // Reporting CANCELED here would drop the coordinator bookkeeping while its slots
                // are still owned by user code, so the cancellation stays owned (CANCELING) and
                // retries the reclamation until the execution is quiescent.
                updateJobState(JobStatus.CANCELING);
                schedulePendingCancellationReclaimRetry();
                return;
            }
            updateJobState(JobStatus.CANCELED);
            jobEndFuture.complete(new JobResult(JobStatus.CANCELED));
        } else {
            updateJobState(JobStatus.CANCELING);
        }
    }

    /**
     * Stops the tasks of a pending job that still owns deployed task groups and releases their
     * slots.
     *
     * <p>A plain pending job has never been dispatched, so no task exists and moving the job
     * straight to an end state is enough. A job recreated after an active-master switch is
     * different: the new master re-enters it into the pending queue while the worker still runs the
     * task groups deployed by the previous master and still owns their slots ({@code
     * JobMaster#getReusableSlot} deliberately reuses them). Such a job is pending only from the
     * coordinator's point of view. Moving it straight to {@link JobStatus#CANCELED} would drop the
     * coordinator bookkeeping while the worker tasks kept running and their slots were never
     * released, permanently poisoning a fixed slot pool. The pending job is also no longer
     * reachable through the running-job map, so its regular task-state callbacks cannot be relied
     * on to release anything: cancel the task groups and release the persisted slot ownership here.
     *
     * <p>Cancelling is not the same as terminating: {@link SubPlan#forceStopPipeline()} only
     * requests the cancellation and publishes a local terminal state. The slots of a retained
     * execution are therefore released only after {@link PhysicalVertex#awaitExecutionTerminated}
     * confirms that the worker execution has terminated or that its worker is gone. If that
     * confirmation does not arrive before the deadline, the ownership is deliberately kept, so a
     * slow or interrupt-resistant task can never write into a slot that was already handed to
     * another job; the failed reclamation is logged instead of being reported as freed capacity.
     *
     * <p>A caller that receives {@code false} must not publish a terminal state: it keeps the job
     * in {@link JobStatus#CANCELING}, calls {@link #schedulePendingCancellationReclaimRetry()} and
     * returns, so this plan stays the owner of the retained slots until they are confirmed
     * quiescent. Both {@link #cancelJob()} and {@link #stopJob()} follow that contract.
     *
     * @return {@code true} when nothing is left to reclaim and the caller may publish {@link
     *     JobStatus#CANCELED}; {@code false} when at least one retained execution did not confirm
     *     termination, in which case its slots are still owned and the caller must keep the job in
     *     {@link JobStatus#CANCELING} and retry the reclamation
     */
    private boolean cancelDeployedTasksOfPendingJob() {
        if (pipelineList.stream()
                .allMatch(
                        pipeline ->
                                pipeline.getPipelineState() == null
                                        || PipelineStatus.CREATED.equals(
                                                pipeline.getPipelineState()))) {
            return true;
        }
        log.info(
                "{} is pending but still owns deployed tasks, cancel them before ending",
                jobFullName);
        jobMaster.neverNeedRestore();
        pipelineList.forEach(SubPlan::markCancelRequested);
        pipelineList.forEach(SubPlan::forceStopPipeline);
        if (!awaitDeployedTasksTerminated()) {
            log.error(
                    "{} still has worker tasks that did not confirm termination, keeping their slot allocations instead of reporting freed capacity.",
                    jobFullName);
            return false;
        }
        boolean allReleased = true;
        for (SubPlan pipeline : pipelineList) {
            // Attempt every pipeline even if one release fails. A failed pipeline keeps its
            // ownership record, so returning false sends its cancel through the existing
            // pending-cancellation retry path instead of publishing CANCELED with a held slot.
            allReleased &= jobMaster.releasePipelineResource(pipeline);
        }
        return allReleased;
    }

    /**
     * Retries the reclamation of a pending cancel or stop whose retained worker execution outlived
     * the first budget.
     *
     * <p>The cancel or stop request already removed the pending entry from the coordinator, so this
     * plan is the only owner left for those slots. It therefore keeps the job in {@link
     * JobStatus#CANCELING} and re-runs the owned reclamation until the execution is quiescent; only
     * then does the job become terminal. Reporting CANCELED earlier would advertise capacity that
     * user code can still write to.
     */
    private void schedulePendingCancellationReclaimRetry() {
        jobMaster
                .getExecutorService()
                .submit(
                        () -> {
                            try {
                                Thread.sleep(PENDING_CANCEL_RECLAIM_RETRY_INTERVAL_MILLIS);
                                if (getJobStatus().isEndState()) {
                                    return;
                                }
                                // forceStop() published CANCELED on the vertices during the first
                                // attempt, so only this retry can still ask the worker to stop. Do
                                // it before polling, otherwise a task whose first cancel never
                                // reached the worker would keep running forever.
                                pipelineList.forEach(SubPlan::renewCancelRequestsOfRetainedTasks);
                                if (cancelDeployedTasksOfPendingJob()) {
                                    updateJobState(JobStatus.CANCELED);
                                    jobEndFuture.complete(new JobResult(JobStatus.CANCELED));
                                    log.info(
                                            "{} confirmed termination of its retained worker tasks and completed the pending cancellation",
                                            jobFullName);
                                } else {
                                    log.warn(
                                            "{} still cannot reclaim its retained worker slots, retrying the pending cancellation",
                                            jobFullName);
                                    schedulePendingCancellationReclaimRetry();
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                log.warn(
                                        "{} was interrupted while retrying its pending cancellation",
                                        jobFullName);
                            } catch (Throwable e) {
                                log.error(
                                        "{} failed to retry the pending cancellation reclamation: {}",
                                        jobFullName,
                                        ExceptionUtils.getMessage(e));
                                schedulePendingCancellationReclaimRetry();
                            }
                        });
    }

    /**
     * Re-arms a cancellation that was persisted before an active-master switch.
     *
     * <p>A rebuilt plan whose job state is {@link JobStatus#CANCELING} must not re-enter the
     * ordinary restore admission path: overwriting the persisted state with {@link
     * JobStatus#PENDING} loses the cancellation intent and can deploy another execution while the
     * retained worker task groups still own their slots. Instead keep the job in CANCELING and
     * drive the same owned reclamation as the pending-cancellation retry: cancel the checkpoint
     * coordinators, re-send the cancel request to retained worker executions and only release the
     * slot ownership after their termination is confirmed.
     */
    public void resumeCancellationAfterMasterSwitch() {
        if (!JobStatus.CANCELING.equals(getJobStatus())) {
            return;
        }
        jobMaster.neverNeedRestore();
        pipelineList.forEach(SubPlan::markCancelRequested);
        jobMaster
                .getExecutorService()
                .submit(
                        () -> {
                            try {
                                // The checkpoint coordinator is recreated on the new master, so
                                // cancel it again before stopping the retained task groups.
                                pipelineList.forEach(SubPlan::cancelPipeline);
                                if (cancelDeployedTasksOfPendingJob()) {
                                    updateJobState(JobStatus.CANCELED);
                                    jobEndFuture.complete(new JobResult(JobStatus.CANCELED));
                                    log.info(
                                            "{} resumed and confirmed its persisted cancellation after the master switch",
                                            jobFullName);
                                } else {
                                    log.warn(
                                            "{} cannot reclaim its retained worker slots after the master switch, retrying the persisted cancellation",
                                            jobFullName);
                                    schedulePendingCancellationReclaimRetry();
                                }
                            } catch (Throwable e) {
                                log.error(
                                        "{} failed to resume the persisted cancellation after the master switch: {}",
                                        jobFullName,
                                        ExceptionUtils.getMessage(e));
                                schedulePendingCancellationReclaimRetry();
                            }
                        });
    }

    /**
     * Waits until every task group this plan retained on a worker has terminated, or its worker is
     * gone. The deadline is shared by all task groups of the plan so a single unresponsive task
     * group cannot multiply the cancel latency.
     *
     * @return {@code true} when no retained worker execution is left, {@code false} on timeout
     */
    private boolean awaitDeployedTasksTerminated() {
        // A monotonic clock keeps the budget stable when the master's wall clock is adjusted
        // while the wait is running.
        long deadlineNanos =
                System.nanoTime()
                        + TimeUnit.MILLISECONDS.toNanos(PENDING_CANCEL_TERMINATION_TIMEOUT_MILLIS);
        for (SubPlan pipeline : pipelineList) {
            for (PhysicalVertex vertex : pipeline.getCoordinatorVertexList()) {
                if (!vertex.awaitExecutionTerminated(
                        deadlineNanos, PENDING_CANCEL_TERMINATION_POLL_INTERVAL_MILLIS)) {
                    return false;
                }
            }
            for (PhysicalVertex vertex : pipeline.getPhysicalVertexList()) {
                if (!vertex.awaitExecutionTerminated(
                        deadlineNanos, PENDING_CANCEL_TERMINATION_POLL_INTERVAL_MILLIS)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Revalidate a retry before resetting its terminal state. Pipelines can restore concurrently. A
     * subplan already holds its own monitor, so it must never wait for the savepoint writer. If the
     * writer holds the gate, the caller completes this subplan in its terminal state. This retry is
     * not replayed even if savepoint initiation fails and the job returns to RUNNING.
     */
    boolean tryRestorePipeline(BooleanSupplier restore) {
        if (!restoreGate.readLock().tryLock()) {
            return false;
        }
        try {
            JobStatus status = getJobStatus();
            return status != null
                    && !status.isEndState()
                    && status != JobStatus.DOING_SAVEPOINT
                    && status != JobStatus.CANCELING
                    && status != JobStatus.FAILING
                    && restore.getAsBoolean();
        } finally {
            restoreGate.readLock().unlock();
        }
    }

    /** Publish the savepoint state only after previously authorized restores have finished. */
    public void savepointJob() {
        restoreGate.writeLock().lock();
        try {
            beginSavepoint();
        } finally {
            restoreGate.writeLock().unlock();
        }
    }

    private void beginSavepoint() {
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
        JobStatus jobStatus = getJobStatus();
        if (jobStatus.isEndState()) {
            log.warn("{} is in end state {}, can not be stop", jobFullName, jobStatus);
            return;
        }

        if (jobStatus.ordinal() <= JobStatus.PENDING.ordinal()) {
            // A pending job normally has not started running, so it can be set directly to
            // CANCELED. A job restored after a master switch is the exception: it is pending only
            // from the coordinator's point of view while its worker task groups still run, and a
            // retained execution that does not confirm termination keeps its slots, so the stop
            // stays owned exactly like the pending cancel path instead of reporting freed capacity.
            if (!cancelDeployedTasksOfPendingJob()) {
                updateJobState(JobStatus.CANCELING);
                schedulePendingCancellationReclaimRetry();
                return;
            }
            updateJobState(JobStatus.CANCELED);
            completeJobEndFuture(new JobResult(JobStatus.CANCELED, null));
        } else if (jobStatus == JobStatus.DOING_SAVEPOINT) {
            this.pipelineList.forEach(SubPlan::stopPipelineWithCheckpointFallback);
        } else {
            updateJobState(JobStatus.CANCELING);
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
