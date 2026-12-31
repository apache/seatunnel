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
import org.apache.seatunnel.engine.server.dag.physical.SavepointHandover.Phase;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import com.hazelcast.map.IMap;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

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
     * <p>A takeover records surviving grants only. A subsequent restart may add missing entries or
     * replace released grants while another pipeline is reading its own futures.
     */
    private Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyResourceFutures =
            new ConcurrentHashMap<>();

    /** Whether we make the job end when pipeline turn to end state. */
    private boolean makeJobEndWhenPipelineEnded = true;

    private volatile boolean isRunning = false;
    private boolean forceStopOnStart;
    // A failed reply to a REJECT does not prove that the state transition took effect.
    private String pendingRejection;
    private UUID savepointRequest;
    private volatile Phase savepointPhase;
    private boolean savepointForceStopped;

    // A savepoint targets the executions it started with. Never reset those executions while
    // the barrier outcome is pending. Do not take the plan monitor from a SubPlan callback:
    // cancellation can hold that monitor while acquiring the SubPlan monitor in the other order.
    private final Object retryLock = new Object();
    private int restartingPipelines;
    private boolean preparingSavepoint;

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
                        }
                        finishedPipelineNum.incrementAndGet();
                        finishAfterPipelines();
                    } catch (Throwable e) {
                        // Because only cancelJob or releasePipelineResource can throw exception, so
                        // we only output log here
                        log.error(ExceptionUtils.getMessage(e));
                    }
                },
                jobMaster.getExecutorService());
    }

    public synchronized void cancelJob() {
        JobStatus jobStatus = getJobStatus();
        if (jobStatus.isEndState()) {
            log.warn(
                    String.format(
                            "%s is in end state %s, can not be cancel", jobFullName, jobStatus));
            return;
        }

        if (((JobStatus) runningJobStateIMap.get(jobId)).ordinal() <= JobStatus.PENDING.ordinal()) {
            // Tasks with the status 'INITIALIZING', 'CREATED', 'PENDING' need to be set directly to
            // the 'CANCELLED' state because it has not yet started running
            updateJobState(JobStatus.CANCELED);
            jobEndFuture.complete(new JobResult(JobStatus.CANCELED));
        } else {
            updateJobState(JobStatus.CANCELING);
            finishAfterPipelines();
        }
    }

    /** The final task callback and the checkpoint receipt can arrive in either order. */
    private synchronized void finishAfterPipelines() {
        boolean finished = finishedPipelineNum.get() == pipelineList.size();
        boolean failed = failedPipelineNum.get() > 0;
        boolean stopOnFailure = failed && makeJobEndWhenPipelineEnded;
        if ((!finished && !stopOnFailure) || !jobMaster.isActive()) {
            return;
        }
        JobStatus current = getJobStatus();
        if (current == null || current.isEndState()) {
            return;
        }
        // A failure callback can beat the savepoint receipt. Retiring the master here would
        // strand ISSUED and discard the decision. Resolution calls this same method again.
        if (current == JobStatus.DOING_SAVEPOINT
                && (savepointPhase == Phase.PREPARED || savepointPhase == Phase.ISSUED)) {
            return;
        }
        if (stopOnFailure && current != JobStatus.FAILING) {
            updateJobState(JobStatus.FAILING);
        }
        if (!finished) {
            return;
        }
        if (failed || current == JobStatus.FAILING) {
            updateJobState(JobStatus.FAILED);
        } else if (current == JobStatus.CANCELING) {
            updateJobState(JobStatus.CANCELED);
        } else if (current == JobStatus.DOING_SAVEPOINT && savepointPhase == Phase.CONFIRMED) {
            updateJobState(JobStatus.SAVEPOINT_DONE);
        } else if (canceledPipelineNum.get() > 0) {
            updateJobState(JobStatus.CANCELED);
        } else if (current != JobStatus.DOING_SAVEPOINT) {
            updateJobState(JobStatus.FINISHED);
        } else if (savepointPhase == Phase.UNCERTAIN || savepointPhase == null) {
            updateJobState(JobStatus.FAILED);
        }
    }

    public String savepointStateKey() {
        return SavepointHandover.key(jobId, jobMaster.getRunIdentity());
    }

    private SavepointHandover handover() {
        return new SavepointHandover(runningJobStateIMap, jobId, jobMaster.getRunIdentity());
    }

    public void savepointJob() {
        prepareSavepoint(UUID.randomUUID());
    }

    /** Idempotent if a successful state publication lost its reply. */
    public synchronized UUID prepareSavepoint(UUID request) {
        synchronized (retryLock) {
            if (restartingPipelines != 0) {
                throw new SeaTunnelEngineException(
                        "Pipeline restart in progress for " + jobFullName);
            }
            preparingSavepoint = true;
        }
        try {
            return recordSavepoint(request);
        } finally {
            synchronized (retryLock) {
                preparingSavepoint = false;
            }
        }
    }

    /** Admit concurrent pipeline retries, excluding savepoint preparation in both directions. */
    boolean tryRestartPipeline(BooleanSupplier restart) {
        synchronized (retryLock) {
            Phase phase = savepointPhase;
            if (preparingSavepoint || (phase != null && phase != Phase.WITHDRAWN)) {
                return false;
            }
            restartingPipelines++;
        }
        try {
            return restart.getAsBoolean();
        } finally {
            synchronized (retryLock) {
                restartingPipelines--;
            }
        }
    }

    private UUID recordSavepoint(UUID request) {
        SavepointHandover receipt = handover();
        boolean changed =
                receipt.decide(
                        () -> {
                            JobStatus state = readStartState();
                            if (jobMaster.isActive()
                                    && state == JobStatus.DOING_SAVEPOINT
                                    && request.equals(savepointRequest)
                                    && receipt.matches(Phase.PREPARED, request)) {
                                return false;
                            }
                            if (!jobMaster.isActive() || state != JobStatus.RUNNING) {
                                throw new SeaTunnelEngineException(
                                        "Cannot start a savepoint for " + jobFullName);
                            }
                            receipt.prepare(request);
                            savepointRequest = request;
                            savepointPhase = Phase.PREPARED;
                            savepointForceStopped = false;
                            storeDecision(JobStatus.RUNNING, JobStatus.DOING_SAVEPOINT);
                            return true;
                        });
        if (changed) {
            reportJobStateEvent(JobStatus.DOING_SAVEPOINT);
        }
        return request;
    }

    /** Only the plan that prepared this particular request may dispatch it. */
    public synchronized UUID issueSavepoint(UUID request) {
        SavepointHandover receipt = handover();
        return receipt.decide(
                () -> {
                    if (savepointPhase != Phase.PREPARED
                            || !request.equals(savepointRequest)
                            || !jobMaster.isActive()
                            || readStartState() != JobStatus.DOING_SAVEPOINT
                            || !receipt.advance(savepointRequest, Phase.PREPARED, Phase.ISSUED)) {
                        throw new SeaTunnelEngineException(
                                "Savepoint ownership changed for " + jobFullName);
                    }
                    savepointPhase = Phase.ISSUED;
                    return savepointRequest;
                });
    }

    public synchronized boolean resolveSavepoint(
            UUID request, boolean completed, boolean notStarted) {
        Phase result = completed ? Phase.CONFIRMED : notStarted ? Phase.WITHDRAWN : Phase.UNCERTAIN;
        SavepointHandover receipt = handover();
        JobStatus target =
                result == Phase.WITHDRAWN
                        ? JobStatus.RUNNING
                        : result == Phase.UNCERTAIN
                                ? (savepointForceStopped ? JobStatus.CANCELING : JobStatus.FAILING)
                                : JobStatus.DOING_SAVEPOINT;
        boolean retry = savepointPhase == result;
        boolean accepted =
                receipt.decide(
                        () -> {
                            if (!jobMaster.isActive() || !request.equals(savepointRequest)) {
                                return false;
                            }
                            JobStatus current = readStartState();
                            if (retry) {
                                // The decision survived a failed finalization read. Resume only its
                                // local effects.
                                return current == target && receipt.matches(result, request);
                            }
                            if (savepointPhase != Phase.ISSUED) {
                                return false;
                            }
                            // The state CAS may have succeeded even if both the reply and
                            // the read-back failed. Only our own durable receipt proves it.
                            if (current == target
                                    && target != JobStatus.DOING_SAVEPOINT
                                    && receipt.matches(result, request)) {
                                savepointPhase = result;
                                return true;
                            }
                            if (current != JobStatus.DOING_SAVEPOINT
                                    || !receipt.advance(request, Phase.ISSUED, result)) {
                                return false;
                            }
                            storeDecision(current, target);
                            savepointPhase = result;
                            return true;
                        });
        if (!accepted) {
            return false;
        }
        if (result == Phase.UNCERTAIN) {
            jobMaster.neverNeedRestore();
            if (!savepointForceStopped) {
                errorBySubPlan.compareAndSet(null, "Unconfirmed savepoint for " + jobFullName);
            }
        }
        if (!retry && target != JobStatus.DOING_SAVEPOINT) {
            reportJobStateEvent(target);
        }
        // A durable decision does not imply all pipelines stopped. A transient checkpoint
        // read can interrupt this loop. Resume the same decision without reissuing barriers.
        if (result == Phase.UNCERTAIN && finishedPipelineNum.get() < pipelineList.size()) {
            for (SubPlan pipeline : pipelineList) {
                if (!pipeline.getPipelineState().isEndState()) {
                    pipeline.stopPipelineWithCheckpointFallback();
                }
            }
        }
        finishAfterPipelines();
        return completed;
    }

    public JobStatus recoverSavepoint() {
        return recoverSavepoint(jobMaster::isActive);
    }

    /** Decide before queueing so an ambiguous, already stopping job never waits for new slots. */
    public synchronized JobStatus recoverSavepoint(BooleanSupplier ownsRecovery) {
        SavepointHandover receipt = handover();
        JobStatus changed =
                receipt.decide(
                        () -> {
                            JobStatus current = readStartState();
                            if (!jobMaster.isActive()
                                    || current != JobStatus.DOING_SAVEPOINT
                                    || !ownsRecovery.getAsBoolean()) {
                                return null;
                            }
                            savepointPhase = receipt.recover();
                            if (savepointPhase == Phase.CONFIRMED) {
                                // Only drain outstanding terminal callbacks. Never start another
                                // execution.
                                return null;
                            }
                            boolean withdrawn = savepointPhase == Phase.WITHDRAWN;
                            if (!withdrawn) {
                                errorBySubPlan.compareAndSet(
                                        null,
                                        "Unknown savepoint outcome after master failover for "
                                                + jobFullName);
                            }
                            JobStatus target = withdrawn ? JobStatus.RUNNING : JobStatus.FAILING;
                            storeDecision(current, target);
                            return target;
                        });
        if (changed == null) {
            return readStartState();
        }
        reportJobStateEvent(changed);
        return changed;
    }

    /** A failed savepoint must drain its pipelines without claiming a user cancellation. */
    public synchronized void savepointFailed() {
        if (getJobStatus() == JobStatus.DOING_SAVEPOINT) {
            if (savepointPhase == Phase.ISSUED) {
                resolveSavepoint(savepointRequest, false, false);
            } else if (savepointPhase != Phase.CONFIRMED) {
                updateJobState(savepointForceStopped ? JobStatus.CANCELING : JobStatus.FAILING);
                finishAfterPipelines();
            }
        }
    }

    public synchronized void stopJob() {
        JobStatus jobStatus = getJobStatus();
        if (jobStatus.isEndState()) {
            log.warn("{} is in end state {}, can not be stop", jobFullName, jobStatus);
            return;
        }

        if (jobStatus.ordinal() <= JobStatus.PENDING.ordinal()) {
            // Tasks with the status 'INITIALIZING', 'CREATED', 'PENDING' need to be set directly to
            // the 'CANCELLED' state because it has not yet started running
            updateJobState(JobStatus.CANCELED);
            completeJobEndFuture(new JobResult(JobStatus.CANCELED, null));
        } else if (jobStatus == JobStatus.DOING_SAVEPOINT) {
            if (finishedPipelineNum.get() == pipelineList.size()) {
                updateJobState(
                        savepointPhase == Phase.CONFIRMED
                                ? JobStatus.SAVEPOINT_DONE
                                : JobStatus.CANCELED);
                return;
            }
            if (savepointPhase != Phase.CONFIRMED) {
                savepointForceStopped = true;
            }
            this.pipelineList.forEach(SubPlan::stopPipelineWithCheckpointFallback);
        } else {
            updateJobState(JobStatus.CANCELING);
            this.pipelineList.forEach(SubPlan::forceStopPipeline);
            finishAfterPipelines();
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

            // A later stop can accelerate cancellation, but cannot turn a failure into a cancel.
            if (current == JobStatus.FAILING && targetState == JobStatus.CANCELING) {
                return;
            }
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

    /** Retry reads only. Never replay deployment or a pipeline callback on an ambiguous reply. */
    private JobStatus readStartState() {
        try {
            return getJobStatus();
        } catch (RuntimeException unavailable) {
            if (!ExceptionUtil.isOperationNeedRetryException(unavailable)) {
                throw unavailable;
            }
            return getJobStatus();
        }
    }

    public String getJobFullName() {
        return jobFullName;
    }

    public void makeJobFailing(Throwable e) {
        errorBySubPlan.compareAndSet(null, ExceptionUtils.getMessage(e));
        updateJobState(JobStatus.FAILING);
    }

    /** Publish a pre-start decision without driving the live state machine on a lost IMap reply. */
    public synchronized void transitionBeforeStart(JobStatus expected, JobStatus target) {
        if (isRunning || expected == null || expected.isEndState()) {
            throw new IllegalStateException("Cannot prepare " + jobFullName + " from " + expected);
        }
        publishDecision(expected, target);
    }

    private void publishDecision(JobStatus expected, JobStatus target) {
        storeDecision(expected, target);
        if (expected != target) {
            reportJobStateEvent(target);
        }
    }

    /** Savepoint decisions share a cluster lock. Invoke listeners only after releasing it. */
    private void storeDecision(JobStatus expected, JobStatus target) {
        if (expected != target) {
            updateStateTimestamps(target);
            try {
                if (!runningJobStateIMap.replace(jobId, expected, target)
                        && readStartState() != target) {
                    throw new SeaTunnelEngineException(
                            "State changed before starting " + jobFullName);
                }
            } catch (RuntimeException uncertain) {
                if (!ExceptionUtil.isOperationNeedRetryException(uncertain)
                        || readStartState() != target) {
                    throw uncertain;
                }
            }
            log.info(
                    String.format("%s turned from state %s to %s.", jobFullName, expected, target));
        }
    }

    /** Unlike a new submission, a restored plan must stop its existing executions on rejection. */
    public synchronized void rejectBeforeStart(Throwable reason) {
        JobStatus status = readStartState();
        if (status == JobStatus.CANCELING || status == JobStatus.FAILING) {
            return;
        }
        pendingRejection = ExceptionUtils.getMessage(reason);
        transitionBeforeStart(status, JobStatus.FAILING);
    }

    /** Queue ownership can move to the runner before it has attached the pipeline callbacks. */
    public synchronized boolean cancelBeforeStart(boolean force) {
        if (isRunning) {
            return false;
        }
        JobStatus status = readStartState();
        if (status == null || status.isEndState()) {
            return true;
        }
        if (status != JobStatus.FAILING) {
            transitionBeforeStart(status, JobStatus.CANCELING);
        }
        forceStopOnStart |= force;
        return true;
    }

    public void startJob() {
        startOrDrain(null);
    }

    /** Drain a partial takeover in the same plan. Never install a second set of callbacks. */
    public void abortStartup(Throwable failure) {
        startOrDrain(failure);
    }

    /**
     * Retry only the persistent decision. The runner remains the owner during an outage and
     * releases the plan lock between reads. Never retry deployment or callback registration.
     */
    private void startOrDrain(Throwable failure) {
        JobStatus decision;
        boolean force = false;
        boolean retry = false;
        while (true) {
            if (retry && !jobMaster.awaitStartupRetry()) {
                return;
            }
            synchronized (this) {
                if (!jobMaster.isActive()) {
                    return;
                }
                try {
                    decision = decideStartup(failure);
                } catch (RuntimeException unavailable) {
                    if (!ExceptionUtil.isOperationNeedRetryException(unavailable)) {
                        throw unavailable;
                    }
                    log.warn("Retrying startup decision for {}", jobFullName, unavailable);
                    retry = true;
                    continue;
                }
                if (decision != null && !decision.isEndState()) {
                    isRunning = true;
                    if (decision == JobStatus.SCHEDULED || decision == JobStatus.RUNNING) {
                        startPipelines();
                        break;
                    }
                    jobMaster.neverNeedRestore();
                    pipelineList.forEach(SubPlan::markCancelRequested);
                    force = forceStopOnStart;
                }
                break;
            }
        }

        if (decision == JobStatus.RUNNING) {
            return; // Reattachment preserves the existing phase.
        }
        if (decision == JobStatus.SCHEDULED) {
            publishRunning();
            return;
        }
        // Releasing slots and waiting for a checkpoint can block. A concurrent force-stop
        // must still be able to acquire the plan lock.
        jobMaster.releaseInitialGrants();
        if (decision == null) {
            jobMaster.interrupt();
        } else if (decision.isEndState()) {
            jobEndFuture.complete(new JobResult(decision, errorBySubPlan.get()));
        } else {
            if (force) {
                for (SubPlan pipeline : pipelineList) {
                    if (!jobMaster.isActive()) {
                        return;
                    }
                    pipeline.forceStopPipeline();
                }
            }
            for (SubPlan pipeline : pipelineList) {
                if (!jobMaster.isActive()) {
                    return;
                }
                pipeline.resumeCancellation();
            }
        }
    }

    private JobStatus decideStartup(Throwable failure) {
        JobStatus status = getJobStatus();
        if (status == null) {
            return null;
        }
        if (status == JobStatus.FAILING && pendingRejection != null) {
            errorBySubPlan.compareAndSet(null, pendingRejection);
        }
        pendingRejection = null;
        if (status.isEndState() || status == JobStatus.CANCELING || status == JobStatus.FAILING) {
            return status;
        }
        if (failure != null) {
            errorBySubPlan.compareAndSet(null, ExceptionUtils.getMessage(failure));
            publishDecision(status, JobStatus.FAILING);
            return JobStatus.FAILING;
        }
        if (status == JobStatus.DOING_SAVEPOINT) {
            return recoverSavepoint();
        }
        if (status == JobStatus.RUNNING) {
            return status;
        }
        publishDecision(status, JobStatus.SCHEDULED);
        return JobStatus.SCHEDULED;
    }

    private void startPipelines() {
        if (jobMaster.acceptInitialGrants()) {
            for (SubPlan pipeline : pipelineList) {
                if (!canSchedule()) {
                    return;
                }
                if (pipeline.getPipelineState() != PipelineStatus.CREATED) {
                    pipeline.restorePipelineState();
                }
            }
        }
        startCreatedPipelines();
    }

    private boolean canSchedule() {
        return isRunning && jobMaster.isActive();
    }

    private void startCreatedPipelines() {
        for (SubPlan pipeline : pipelineList) {
            if (!canSchedule()) {
                return;
            }
            if (pipeline.getCurrPipelineStatus() == PipelineStatus.CREATED) {
                pipeline.startSubPlanStateProcess();
            }
        }
    }

    /**
     * A lost reply must never replay a deployment. A cancellation or completion that wins during
     * backoff already owns the next transition. RUNNING itself has no entry action.
     */
    private void publishRunning() {
        do {
            synchronized (this) {
                if (!canSchedule()) {
                    return;
                }
                try {
                    if (readStartState() == JobStatus.SCHEDULED && canSchedule()) {
                        publishDecision(JobStatus.SCHEDULED, JobStatus.RUNNING);
                    }
                    return;
                } catch (RuntimeException unavailable) {
                    if (!ExceptionUtil.isOperationNeedRetryException(unavailable)) {
                        throw unavailable;
                    }
                    log.warn("Retrying RUNNING publication for {}", jobFullName, unavailable);
                }
            }
        } while (jobMaster.awaitStartupRetry());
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
                startCreatedPipelines();
                if (canSchedule()) {
                    updateJobState(JobStatus.RUNNING);
                }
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
