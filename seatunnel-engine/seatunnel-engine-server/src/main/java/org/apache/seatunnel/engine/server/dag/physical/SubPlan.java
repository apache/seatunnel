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

import org.apache.seatunnel.api.common.multitable.MultiTableFailureHelper;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineExecutionState;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.checkpoint.handover.FinalCheckpointRecovery;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import com.hazelcast.map.IMap;
import lombok.Data;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

@Data
@Slf4j
public class SubPlan {

    /** The max num pipeline can restore. */
    private final int pipelineMaxRestoreNum;

    private final int pipelineRestoreIntervalSeconds;

    private final List<PhysicalVertex> physicalVertexList;

    private final List<PhysicalVertex> coordinatorVertexList;

    private final int pipelineId;

    private final AtomicInteger finishedTaskNum = new AtomicInteger(0);

    private final AtomicInteger canceledTaskNum = new AtomicInteger(0);

    private final AtomicInteger failedTaskNum = new AtomicInteger(0);

    private final String pipelineFullName;

    private final IMap<Object, Object> runningJobStateIMap;
    private final Map<String, String> tags;

    /**
     * Timestamps (in milliseconds) as returned by {@code System.currentTimeMillis()} when the
     * pipeline transitioned into a certain state. The index into this array is the ordinal of the
     * enum value, i.e. the timestamp when the graph went into state "RUNNING" is at {@code
     * stateTimestamps[RUNNING.ordinal()]}.
     */
    private final IMap<Object, Long[]> runningJobStateTimestampsIMap;

    /**
     * Complete this future when this sub plan complete. When this future completed, the
     * waitForCompleteBySubPlan in {@link PhysicalPlan } whenComplete method will be called.
     */
    private CompletableFuture<PipelineExecutionState> pipelineFuture;

    private final PipelineLocation pipelineLocation;

    /** The error throw by physicalVertex, should be set when physicalVertex throw error. */
    private AtomicReference<String> errorByPhysicalVertex = new AtomicReference<>();

    /**
     * Why each earlier run of this pipeline ended, oldest first.
     *
     * <p>{@link #errorByPhysicalVertex} only holds the current attempt and is replaced on every
     * restore, so by the time anyone looks at a pipeline that has restarted repeatedly the reasons
     * are gone. The restore counter then says a crash loop is happening without saying what is
     * causing it, which is the first thing an operator needs.
     *
     * <p>The size is bounded twice over: a restore only happens while {@code pipelineRestoreNum <
     * pipelineMaxRestoreNum}, which {@code job.retry.times} sets and defaults to 3, and {@link
     * #MAX_RETAINED_RESTORE_CAUSES} caps it regardless in case that is configured high. Each entry
     * is truncated, so the whole list stays small enough to live beside the pipeline.
     */
    private final Queue<String> restoreCauses = new ConcurrentLinkedQueue<>();

    /** Upper bound on {@link #restoreCauses}, independent of {@code job.retry.times}. */
    private static final int MAX_RETAINED_RESTORE_CAUSES = 16;

    /** Longest retained cause. Enough for a message and the first frames that matter. */
    private static final int MAX_RESTORE_CAUSE_LENGTH = 2048;

    private final ExecutorService executorService;

    private JobMaster jobMaster;

    private PassiveCompletableFuture<Void> reSchedulerPipelineFuture;

    private AtomicInteger pipelineRestoreNum;

    private final Object restoreLock = new Object();

    private volatile PipelineStatus currPipelineStatus;

    /**
     * Set as soon as cancellation of this pipeline is requested, before any blocking work in {@link
     * #cancelPipeline()}. While the pipeline state has not left {@code RUNNING} yet (the cancel
     * loop has not reached this pipeline, or {@code cancelPipeline()} is still cancelling the
     * checkpoint coordinator), {@code CoordinatorService.makeTasksFailed()} may complete the
     * remaining vertices as FAILED; this flag lets the failed-task callback and the end-state
     * computation honor the in-flight cancel so the pipeline resolves to CANCELED (#12353).
     */
    private volatile boolean cancelRequested = false;

    public volatile boolean isRunning = false;

    private Map<TaskGroupLocation, SlotProfile> slotProfiles;

    public SubPlan(
            int pipelineId,
            int totalPipelineNum,
            long initializationTimestamp,
            @NonNull List<PhysicalVertex> physicalVertexList,
            @NonNull List<PhysicalVertex> coordinatorVertexList,
            @NonNull JobImmutableInformation jobImmutableInformation,
            @NonNull ExecutorService executorService,
            @NonNull IMap runningJobStateIMap,
            @NonNull IMap runningJobStateTimestampsIMap,
            Map<String, String> tags) {
        this.pipelineId = pipelineId;
        this.pipelineLocation =
                new PipelineLocation(jobImmutableInformation.getJobId(), pipelineId);
        this.pipelineFuture = new CompletableFuture<>();
        this.physicalVertexList = physicalVertexList;
        this.coordinatorVertexList = coordinatorVertexList;
        pipelineRestoreNum = new AtomicInteger();
        pipelineMaxRestoreNum =
                Integer.parseInt(
                        jobImmutableInformation
                                .getJobConfig()
                                .getEnvOptions()
                                .computeIfAbsent(
                                        EnvCommonOptions.JOB_RETRY_TIMES.key(),
                                        key -> EnvCommonOptions.JOB_RETRY_TIMES.defaultValue())
                                .toString());
        pipelineRestoreIntervalSeconds =
                Integer.parseInt(
                        jobImmutableInformation
                                .getJobConfig()
                                .getEnvOptions()
                                .computeIfAbsent(
                                        EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS.key(),
                                        key ->
                                                EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS
                                                        .defaultValue())
                                .toString());
        Long[] stateTimestamps = new Long[PipelineStatus.values().length];
        if (runningJobStateTimestampsIMap.get(pipelineLocation) == null) {
            stateTimestamps[PipelineStatus.INITIALIZING.ordinal()] = initializationTimestamp;
            runningJobStateTimestampsIMap.put(pipelineLocation, stateTimestamps);
        }

        if (runningJobStateIMap.get(pipelineLocation) == null) {
            // we must update runningJobStateTimestampsIMap first and then can update
            // runningJobStateIMap
            stateTimestamps[PipelineStatus.CREATED.ordinal()] = System.currentTimeMillis();
            runningJobStateTimestampsIMap.put(pipelineLocation, stateTimestamps);

            runningJobStateIMap.put(pipelineLocation, PipelineStatus.CREATED);
        }

        this.currPipelineStatus = (PipelineStatus) runningJobStateIMap.get(pipelineLocation);

        this.pipelineFullName =
                String.format(
                        "Job %s (%s), Pipeline: [(%d/%d)]",
                        jobImmutableInformation.getJobConfig().getName(),
                        jobImmutableInformation.getJobId(),
                        pipelineId,
                        totalPipelineNum);
        this.runningJobStateIMap = runningJobStateIMap;
        this.runningJobStateTimestampsIMap = runningJobStateTimestampsIMap;
        this.executorService = executorService;
        this.tags = tags;
    }

    public synchronized PassiveCompletableFuture<PipelineExecutionState> initStateFuture() {
        // reset errorByPhysicalVertex when restore pipeline
        errorByPhysicalVertex = new AtomicReference<>();
        physicalVertexList.forEach(
                physicalVertex -> {
                    addPhysicalVertexCallBack(physicalVertex.initStateFuture(), physicalVertex);
                });

        coordinatorVertexList.forEach(
                coordinator -> {
                    addPhysicalVertexCallBack(coordinator.initStateFuture(), coordinator);
                });

        this.pipelineFuture = new CompletableFuture<>();
        return new PassiveCompletableFuture<>(pipelineFuture);
    }

    private void addPhysicalVertexCallBack(
            PassiveCompletableFuture<TaskExecutionState> future, PhysicalVertex task) {
        future.thenAcceptAsync(
                executionState -> {
                    try {
                        log.info(
                                "{} future complete with state {}",
                                task.getTaskFullName(),
                                executionState.getExecutionState());
                        // We need not handle t, Because we will not return t from PhysicalVertex
                        if (ExecutionState.CANCELED.equals(executionState.getExecutionState())) {
                            canceledTaskNum.incrementAndGet();
                        } else if (ExecutionState.FAILED.equals(
                                executionState.getExecutionState())) {
                            log.error(
                                    String.format(
                                            "Task %s Failed in %s, Begin to cancel other tasks in this pipeline.",
                                            executionState.getTaskGroupLocation(),
                                            this.getPipelineFullName()));
                            failedTaskNum.incrementAndGet();
                            errorByPhysicalVertex.compareAndSet(
                                    null, executionState.getThrowableMsg());
                            // A worker failure must not overwrite a cancellation that has
                            // already started: keep CANCELING until the end-state
                            // computation so the pipeline resolves to CANCELED instead of
                            // FAILED (#12353). The request may still be in flight while the
                            // pipeline state has not left RUNNING (e.g. cancelPipeline() is
                            // still cancelling the checkpoint coordinator), hence the
                            // cancelRequested check.
                            if (!cancelRequested
                                    && !PipelineStatus.CANCELING.equals(getPipelineState())) {
                                updatePipelineState(PipelineStatus.FAILING);
                            }
                        }

                        if (finishedTaskNum.incrementAndGet()
                                == (physicalVertexList.size() + coordinatorVertexList.size())) {
                            PipelineStatus pipelineEndState = getPipelineEndState();
                            log.info(
                                    String.format(
                                            "%s will end with state %s",
                                            this.pipelineFullName, pipelineEndState));
                            updatePipelineState(pipelineEndState);
                        }
                    } catch (Throwable e) {
                        log.error(
                                String.format(
                                        "Never come here. handle %s %s error",
                                        executionState.getTaskGroupLocation(),
                                        executionState.getExecutionState()),
                                e);
                    }
                },
                executorService);
    }

    private PipelineStatus getPipelineEndState() {
        PipelineStatus pipelineStatus = determinePipelineEndState();
        if (PipelineStatus.FAILED.equals(pipelineStatus)) {
            // we don't care the checkpoint error reason when the task is
            // failed.
            jobMaster.getCheckpointManager().cancelCheckpoint(getPipelineId()).join();
        } else if (PipelineStatus.CANCELED.equals(pipelineStatus)) {
            CheckpointCoordinatorState checkpointCoordinatorState =
                    jobMaster.getCheckpointManager().cancelCheckpoint(getPipelineId()).join();
            if (CheckpointCoordinatorStatus.FAILED.equals(
                    checkpointCoordinatorState.getCheckpointCoordinatorStatus())) {
                pipelineStatus = PipelineStatus.FAILED;
                errorByPhysicalVertex.compareAndSet(
                        null, checkpointCoordinatorState.getThrowableMsg());
            }
        } else {
            CheckpointCoordinatorState checkpointCoordinatorState =
                    jobMaster
                            .getCheckpointManager()
                            .waitCheckpointCoordinatorComplete(getPipelineId())
                            .join();

            if (CheckpointCoordinatorStatus.FAILED.equals(
                    checkpointCoordinatorState.getCheckpointCoordinatorStatus())) {
                pipelineStatus = PipelineStatus.FAILED;
                errorByPhysicalVertex.compareAndSet(
                        null, checkpointCoordinatorState.getThrowableMsg());
            } else if (CheckpointCoordinatorStatus.CANCELED.equals(
                    checkpointCoordinatorState.getCheckpointCoordinatorStatus())) {
                pipelineStatus = PipelineStatus.CANCELED;
                errorByPhysicalVertex.compareAndSet(
                        null, checkpointCoordinatorState.getThrowableMsg());
            }
        }
        return pipelineStatus;
    }

    /**
     * Decides the terminal {@link PipelineStatus} of this pipeline from the task counters and the
     * current pipeline state.
     *
     * <p>Precedence: once cancellation has started and a task has actually failed or been canceled,
     * {@code CANCELING} wins over the failure and the pipeline resolves to {@code CANCELED} — the
     * cancellation requested by the user must not be overwritten by a worker failure racing it
     * (#12353). Cancellation counts as started as soon as it has been requested ({@code
     * cancelRequested}), even while the pipeline state has not left {@code RUNNING} yet because the
     * cancel loop has not reached this pipeline or {@code cancelPipeline()} is still cancelling the
     * checkpoint coordinator. A pipeline whose tasks all completed naturally still resolves to
     * {@code FINISHED} even if the pipeline state has not left {@code CANCELING} yet, so a finished
     * pipeline is never reclassified as {@code CANCELED} (which would make it restore-eligible).
     * Otherwise {@code failedTaskNum} wins over {@code canceledTaskNum}, with the {@code FAILING}
     * carve-out (e.g. slot allocation failure before any task ran) still mapping canceled tasks to
     * {@code FAILED}.
     *
     * <p>Runs on the vertex-callback executor, outside the {@code synchronized} monitor of this
     * SubPlan, reading the pipeline state and the task counters without holding it.
     */
    @VisibleForTesting
    PipelineStatus determinePipelineEndState() {
        if ((failedTaskNum.get() > 0 || canceledTaskNum.get() > 0)
                && (cancelRequested || PipelineStatus.CANCELING.equals(getPipelineState()))) {
            // Once cancellation has started, a worker failure must not overwrite the
            // cancellation requested by the user.
            return PipelineStatus.CANCELED;
        }
        if (failedTaskNum.get() > 0) {
            return PipelineStatus.FAILED;
        }
        if (canceledTaskNum.get() > 0) {
            // Because the pipeline state must update by tasks, if the pipeline cannot get enough
            // slots, the pipeline state turns to FAILING and then cancels all tasks in this
            // pipeline. Because the tasks never run, they complete with CANCELED, but the actual
            // status of the pipeline should be FAILED.
            return PipelineStatus.FAILING.equals(getPipelineState())
                    ? PipelineStatus.FAILED
                    : PipelineStatus.CANCELED;
        }
        return PipelineStatus.FINISHED;
    }

    private boolean checkNeedRestore(PipelineStatus pipelineStatus) {
        return canRestorePipeline()
                && !PipelineStatus.FINISHED.equals(pipelineStatus)
                && !MultiTableFailureHelper.isIsolatedFailure(errorByPhysicalVertex.get());
    }

    /** only call when the pipeline will never restart */
    private void notifyCheckpointManagerPipelineEnd(PipelineStatus pipelineStatus) {
        if (jobMaster.getCheckpointManager() == null) {
            return;
        }
        jobMaster
                .getCheckpointManager()
                .listenPipeline(getPipelineLocation().getPipelineId(), pipelineStatus)
                .join();
    }

    private void subPlanDone(PipelineStatus pipelineStatus) {
        try {
            RetryUtils.retryWithException(
                    () -> {
                        jobMaster.enqueuePipelineCleanupIfNeeded(
                                getPipelineLocation(), pipelineStatus);
                        jobMaster.savePipelineMetricsToHistory(getPipelineLocation());
                        try {
                            jobMaster.removeMetricsContext(getPipelineLocation(), pipelineStatus);
                        } catch (Throwable e) {
                            log.error(
                                    "Remove metrics context for pipeline {} failed, with exception: {}",
                                    pipelineFullName,
                                    ExceptionUtils.getMessage(e));
                        }
                        notifyCheckpointManagerPipelineEnd(pipelineStatus);
                        jobMaster.releasePipelineResource(this);
                        return null;
                    },
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            exception -> ExceptionUtil.isOperationNeedRetryException(exception),
                            Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            log.warn(
                    "The cleaning operation before pipeline {} completion is not completed, with exception: {} ",
                    pipelineFullName,
                    ExceptionUtils.getMessage(e));
        }
    }

    /** Bind the final barrier to every deployed group, including enumerators and committers. */
    public Map<Long, Long> finalCheckpointExecutions() {
        Map<Long, Long> executions = new HashMap<>();
        List<PhysicalVertex> vertices = new ArrayList<>(getPhysicalVertexList());
        vertices.addAll(getCoordinatorVertexList());
        for (PhysicalVertex vertex : vertices) {
            long group = vertex.getTaskGroupLocation().getTaskGroupId();
            Long execution = vertex.currentDeploymentId();
            if (execution == null || execution < 0 || executions.put(group, execution) != null) {
                return Map.of();
            }
        }
        return Map.copyOf(executions);
    }

    public boolean allVerticesFinished() {
        return getPhysicalVertexList().stream()
                        .allMatch(v -> v.getExecutionState() == ExecutionState.FINISHED)
                && getCoordinatorVertexList().stream()
                        .allMatch(v -> v.getExecutionState() == ExecutionState.FINISHED);
    }

    private CheckpointCoordinator checkpointCoordinator() {
        return jobMaster.getCheckpointManager() == null
                ? null
                : jobMaster.getCheckpointManager().getCheckpointCoordinator(pipelineId);
    }

    public boolean canRestorePipeline() {
        CheckpointCoordinator coordinator = checkpointCoordinator();
        return (coordinator == null || !coordinator.getFinalCheckpoint().preventsRetry())
                && jobMaster.isNeedRestore()
                && !jobMaster.isSavepointInProgress()
                && getPipelineRestoreNum() < pipelineMaxRestoreNum;
    }

    public synchronized void updatePipelineState(@NonNull PipelineStatus targetState) {
        try {
            PipelineStatus current = (PipelineStatus) runningJobStateIMap.get(pipelineLocation);
            if (current == null) {
                log.warn(
                        "{} current state is null, skip transition to {}",
                        pipelineFullName,
                        targetState);
                return;
            }
            log.debug(
                    String.format(
                            "Try to update the %s state from %s to %s",
                            pipelineFullName, current, targetState));

            if (current.equals(targetState)) {
                log.info(
                        "{} current state equals target state: {}, skip",
                        pipelineFullName,
                        targetState);
                return;
            }

            // consistency check
            if (current.isEndState()) {
                String message = "Pipeline is trying to leave terminal state " + current;
                log.info(message);
                return;
            }

            // now do the actual state transition
            // we must update runningJobStateTimestampsIMap first and then can update
            // runningJobStateIMap
            PipelineStatus finalTargetState = targetState;
            RetryUtils.retryWithException(
                    () -> {
                        updateStateTimestamps(finalTargetState);
                        if (runningJobStateIMap.get(pipelineLocation) != null) {
                            runningJobStateIMap.set(pipelineLocation, finalTargetState);
                        }
                        return null;
                    },
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            exception -> ExceptionUtil.isOperationNeedRetryException(exception),
                            Constant.OPERATION_RETRY_SLEEP));
            this.currPipelineStatus = targetState;
            log.info(
                    String.format(
                            "%s turned from state %s to %s.",
                            pipelineFullName, current, targetState));
            stateProcess();
        } catch (Exception e) {
            log.error(ExceptionUtils.getMessage(e));
            if (!targetState.equals(PipelineStatus.FAILING)) {
                makePipelineFailing(e);
            }
        }
    }

    /**
     * Marks this pipeline as cancel-requested before any vertex can be failed by member removal.
     * Must be called before {@code cancelPipeline()} starts any blocking work (checkpoint
     * cancellation), so a concurrent {@code CoordinatorService.makeTasksFailed()} cannot end the
     * pipeline as FAILED while the cancel is still in flight (#12353).
     */
    public void markCancelRequested() {
        this.cancelRequested = true;
    }

    /** A confirmed savepoint only needs the original task groups' terminal reports. */
    synchronized void resumeSavepoint() {
        if (!getPipelineState().isEndState()) {
            if (getPipelineState() != PipelineStatus.RUNNING
                    || !areAllVerticesRunningOrFinished(
                            coordinatorVertexList, physicalVertexList)) {
                resumeCancellation();
                return;
            }
            checkpointCoordinator()
                    .completeRestoredCheckpoint(
                            new CheckpointCoordinatorState(
                                    CheckpointCoordinatorStatus.SUSPEND, null));
            physicalVertexList.forEach(PhysicalVertex::restoreExecutionState);
            coordinatorVertexList.forEach(PhysicalVertex::restoreExecutionState);
        }
        startSubPlanStateProcess();
    }

    /** Reattach terminal callbacks without replaying DEPLOYING on the new master. */
    synchronized void resumeCancellation() {
        cancelPipeline();
        startSubPlanStateProcess();
    }

    public synchronized void cancelPipeline() {
        // Record the request before cancelCheckpointCoordinator() can block, so the
        // failed-task callback and the end-state computation honor this cancel even though
        // the pipeline state has not left RUNNING yet (#12353).
        markCancelRequested();
        cancelCheckpointCoordinator();
        if (!getPipelineState().isEndState()) {
            updatePipelineState(PipelineStatus.CANCELING);
        }
    }

    public void forceStopPipeline() {
        jobMaster.neverNeedRestore();
        coordinatorVertexList.forEach(PhysicalVertex::forceStop);
        physicalVertexList.forEach(PhysicalVertex::forceStop);
    }

    private void cancelCheckpointCoordinator() {
        if (jobMaster.getCheckpointManager() != null) {
            jobMaster.getCheckpointManager().cancelCheckpoint(pipelineId).join();
        }
    }

    /** Before restore a pipeline, the pipeline must do reset */
    private synchronized void reset() throws Exception {
        resetPipelineState();
        finishedTaskNum.set(0);
        canceledTaskNum.set(0);
        failedTaskNum.set(0);
        // The restored run starts from a clean slate: a cancel request from the previous
        // run must not leak into it (#12353).
        cancelRequested = false;

        coordinatorVertexList.forEach(PhysicalVertex::reset);

        physicalVertexList.forEach(PhysicalVertex::reset);
        // Publish the new checkpoint attempt before accepting a delayed failure callback.
        jobMaster.getCheckpointManager().reportedPipelineRunning(pipelineId, false);
    }

    private void updateStateTimestamps(@NonNull PipelineStatus targetState) {
        // we must update runningJobStateTimestampsIMap first and then can update
        // runningJobStateIMap
        Long[] stateTimestamps = runningJobStateTimestampsIMap.get(pipelineLocation);
        if (stateTimestamps == null) {
            log.warn(
                    "{} state timestamps have already been cleaned, skip persisting transition to {}",
                    pipelineFullName,
                    targetState);
            return;
        }
        stateTimestamps[targetState.ordinal()] = System.currentTimeMillis();
        runningJobStateTimestampsIMap.set(pipelineLocation, stateTimestamps);
    }

    private void resetPipelineState() throws Exception {
        RetryUtils.retryWithException(
                () -> {
                    PipelineStatus pipelineState = getPipelineState();
                    if (!pipelineState.isEndState()) {
                        String message =
                                String.format(
                                        "%s reset state failed, only end state can be reset, current is %s",
                                        getPipelineFullName(), pipelineState);
                        log.error(message);
                        throw new IllegalStateException(message);
                    }
                    log.info(
                            String.format(
                                    "Reset pipeline %s state to %s",
                                    getPipelineFullName(), PipelineStatus.CREATED));
                    updateStateTimestamps(PipelineStatus.CREATED);
                    runningJobStateIMap.set(pipelineLocation, PipelineStatus.CREATED);
                    this.currPipelineStatus = PipelineStatus.CREATED;
                    log.info(
                            String.format(
                                    "Reset pipeline %s state to %s complete",
                                    getPipelineFullName(), PipelineStatus.CREATED));
                    return null;
                },
                new RetryUtils.RetryMaterial(
                        Constant.OPERATION_RETRY_TIME,
                        true,
                        exception -> ExceptionUtil.isOperationNeedRetryException(exception),
                        Constant.OPERATION_RETRY_SLEEP));
    }

    /**
     * Keep why a run ended, dropping the oldest when full.
     *
     * <p>A restore with no recorded error is still worth a placeholder: "restarted and we do not
     * know why" is a different and more alarming state than "restarted because the sink refused the
     * connection", and silently omitting it would make the two look alike.
     */
    @VisibleForTesting
    void retainRestoreCause(int restoreAttempt, String cause) {
        String text =
                cause == null || cause.trim().isEmpty()
                        ? "no error was recorded for this run"
                        : cause.trim();
        if (text.length() > MAX_RESTORE_CAUSE_LENGTH) {
            text = text.substring(0, MAX_RESTORE_CAUSE_LENGTH) + "... (truncated)";
        }
        restoreCauses.add(String.format("restore %s: %s", restoreAttempt, text));
        while (restoreCauses.size() > MAX_RETAINED_RESTORE_CAUSES) {
            restoreCauses.poll();
        }
    }

    /** Why earlier runs of this pipeline ended, oldest first. Never null. */
    public List<String> getRestoreCauses() {
        return new ArrayList<>(restoreCauses);
    }

    /**
     * reset the pipeline and task state and init state future again
     *
     * @return
     */
    private boolean prepareRestorePipeline() {
        synchronized (restoreLock) {
            try {
                pipelineRestoreNum.getAndIncrement();
                // Record why this run ended before anything clears it: reset() runs just below
                // and initStateFuture() replaces errorByPhysicalVertex outright.
                retainRestoreCause(pipelineRestoreNum.get(), errorByPhysicalVertex.get());
                log.info(
                        String.format(
                                "Restore time %s, pipeline %s",
                                pipelineRestoreNum + "", pipelineFullName));
                jobMaster.clearPipelineMetricsForRestore(getPipelineLocation());
                CheckpointCoordinator coordinator = checkpointCoordinator();
                if (coordinator != null) {
                    coordinator.prepareRetry();
                }
                reset();
                jobMaster.getPhysicalPlan().addPipelineEndCallback(this);
                log.info(
                        "Wait {}s and then restore the pipeline {}",
                        pipelineRestoreIntervalSeconds,
                        getPipelineFullName());
                Thread.sleep(pipelineRestoreIntervalSeconds * 1000);
                return true;
            } catch (Throwable e) {
                if (this.currPipelineStatus.isEndState()) {
                    // restore failed
                    return false;
                }
                jobMaster.getPhysicalPlan().addPipelineEndCallback(this);
                return true;
            }
        }
    }

    /** Acquire the retry's slots before resuming the pipeline state machine. */
    public void restorePipeline() {
        try {
            if (!jobMaster.preApplyResources(this)) {
                throw new NoEnoughResourceException();
            }
            if (jobMaster.getCheckpointManager().isCompletedPipeline(pipelineId)) {
                forcePipelineFinish();
            }
            startSubPlanStateProcess();
        } catch (Throwable e) {
            log.error(
                    String.format("Restore pipeline %s error with exception: ", pipelineFullName),
                    e);
            makePipelineFailing(e);
            startSubPlanStateProcess();
        }
    }

    public void stopPipelineWithCheckpointFallback() {
        if (jobMaster.getCheckpointManager() == null) {
            forceStopPipeline();
            return;
        }
        if (jobMaster.getCheckpointManager().isCompletedPipeline(pipelineId)) {
            forcePipelineFinish();
        } else {
            log.warn(
                    "Failed to stop the pipeline gracefully. Falling back to forced stop: {}",
                    pipelineFullName);
            cancelCheckpointCoordinator();
            forceStopPipeline();
        }
    }

    /** If the job state in CheckpointManager is complete, we need force this pipeline finish */
    private void forcePipelineFinish() {
        coordinatorVertexList.forEach(
                coordinator ->
                        coordinator.updateStateByExecutionService(
                                new TaskExecutionState(
                                        coordinator.getTaskGroupLocation(),
                                        ExecutionState.FINISHED)));
        physicalVertexList.forEach(
                task ->
                        task.updateStateByExecutionService(
                                new TaskExecutionState(
                                        task.getTaskGroupLocation(), ExecutionState.FINISHED)));
    }

    /**
     * Resolve a surviving final commit before any vertex can finish the pipeline. Returning false
     * leaves the normal restore path in charge of resuming the running tasks.
     */
    public boolean recoverFinalCheckpoint(CheckpointCoordinator coordinator) {
        FinalCheckpointRecovery recovery = coordinator.getFinalCheckpoint();
        if (!recovery.isRecovering()) {
            return false;
        }
        boolean healthy =
                areAllVerticesRunningOrFinished(
                        getCoordinatorVertexList(), getPhysicalVertexList());
        CheckpointCoordinatorState result =
                recovery.recover(
                        this,
                        healthy,
                        () ->
                                (JobStatus)
                                        getRunningJobStateIMap()
                                                .get(getPipelineLocation().getJobId()));
        CheckpointCoordinatorStatus outcome = result.getCheckpointCoordinatorStatus();
        if (outcome == CheckpointCoordinatorStatus.RUNNING) {
            return false;
        }
        coordinator.completeRestoredCheckpoint(result);
        if (outcome == CheckpointCoordinatorStatus.FAILED && !getPipelineState().isEndState()) {
            makePipelineFailing(new IllegalStateException(result.getThrowableMsg()));
        }
        return true;
    }

    /** restore the pipeline state after new Master Node active */
    public synchronized void restorePipelineState() {
        CheckpointCoordinator coordinator = checkpointCoordinator();
        boolean handled = coordinator != null && recoverFinalCheckpoint(coordinator);

        // if PipelineStatus is less than RUNNING, we need cancel it and reschedule.
        getPhysicalVertexList()
                .forEach(
                        task -> {
                            task.restoreExecutionState();
                        });

        getCoordinatorVertexList()
                .forEach(
                        task -> {
                            task.restoreExecutionState();
                        });

        if (getPipelineState().ordinal() < PipelineStatus.RUNNING.ordinal()) {
            updatePipelineState(PipelineStatus.CANCELING);
        } else if (!handled && PipelineStatus.RUNNING.equals(getPipelineState())) {
            jobMaster
                    .getCheckpointManager()
                    .reportedPipelineRunning(
                            this.getPipelineLocation().getPipelineId(),
                            isCheckpointCoordinatorAlreadyStarted());
        }
        startSubPlanStateProcess();
    }

    /**
     * Determines whether the checkpoint coordinator was already running before a master switch. An
     * unbounded source task group can be FINISHED because the coordinator closed an idle reader,
     * while the remaining reader task groups keep the pipeline running.
     */
    @VisibleForTesting
    boolean isCheckpointCoordinatorAlreadyStarted() {
        // A finished enumerator/committer is not an idle reader: require every coordinator to run.
        return getCoordinatorVertexList().stream()
                        .allMatch(task -> ExecutionState.RUNNING.equals(task.getExecutionState()))
                && getPhysicalVertexList().stream().allMatch(SubPlan::isRecoverableRunningState);
    }

    /**
     * Preserves RUNNING vertices and finished unbounded reader groups only. Failed, unknown,
     * bounded-source and non-source terminal groups must follow the existing restart path.
     */
    @VisibleForTesting
    static boolean isRecoverableRunningState(PhysicalVertex physicalVertex) {
        ExecutionState executionState = physicalVertex.getExecutionState();
        if (ExecutionState.RUNNING.equals(executionState)) {
            return true;
        }
        boolean recoverable =
                physicalVertex.isRecoverableFinishedStateForRunningPipelineRestore(executionState);
        if (recoverable) {
            log.info(
                    "Preserve finished unbounded reader group {} during running-pipeline master restore",
                    physicalVertex.getTaskGroupLocation());
        }
        return recoverable;
    }

    public List<PhysicalVertex> getPhysicalVertexList() {
        return physicalVertexList;
    }

    public List<PhysicalVertex> getCoordinatorVertexList() {
        return coordinatorVertexList;
    }

    public String getPipelineFullName() {
        return pipelineFullName;
    }

    public PipelineStatus getPipelineState() {
        return this.currPipelineStatus;
    }

    public PipelineLocation getPipelineLocation() {
        return pipelineLocation;
    }

    public void setJobMaster(JobMaster jobMaster) {
        this.jobMaster = jobMaster;
        coordinatorVertexList.forEach(coordinator -> coordinator.setJobMaster(jobMaster));
        physicalVertexList.forEach(task -> task.setJobMaster(jobMaster));
    }

    public int getPipelineRestoreNum() {
        return pipelineRestoreNum.get();
    }

    public void handleCheckpointError() {
        handleCheckpointError(() -> true);
    }

    public synchronized void handleCheckpointError(BooleanSupplier sameAttempt) {
        if (!sameAttempt.getAsBoolean()) {
            return;
        }
        log.warn(
                String.format(
                        "%s checkpoint have error, cancel the pipeline", getPipelineFullName()));
        if (!getPipelineState().isEndState()) {
            updatePipelineState(PipelineStatus.CANCELING);
        }
    }

    public void startSubPlanStateProcess() {
        isRunning = true;
        log.info("{} state process is start", getPipelineFullName());
        stateProcess();
    }

    public void stopSubPlanStateProcess() {
        isRunning = false;
        log.info("{} state process is stop", getPipelineFullName());
    }

    /** Read the assignment once and only if this round still has vertices to deploy. */
    private void deployCreated() {
        Map<TaskGroupLocation, SlotProfile> grants = null;
        for (List<PhysicalVertex> vertices : List.of(coordinatorVertexList, physicalVertexList)) {
            for (PhysicalVertex task : vertices) {
                if (task.getExecutionState() != ExecutionState.CREATED) {
                    continue;
                }
                if (grants == null) {
                    grants = jobMaster.getPipelineSlots(getPipelineLocation());
                }
                task.startPhysicalVertex();
                task.makeTaskGroupDeploy(grants.get(task.getTaskGroupLocation()));
            }
        }
    }

    private synchronized void stateProcess() {
        if (!isRunning) {
            log.warn(String.format("%s state process not start", pipelineFullName));
            return;
        }
        PipelineStatus state = getCurrPipelineStatus();
        switch (state) {
            case CREATED:
                updatePipelineState(PipelineStatus.SCHEDULED);
                break;
            case SCHEDULED:
                try {
                    Map<TaskGroupLocation, SlotProfile> slotProfiles =
                            ResourceUtils.applyResourceForPipeline(jobMaster, this);
                    log.debug(
                            "slotProfiles: {}, PipelineLocation: {}",
                            slotProfiles,
                            this.getPipelineLocation());

                    // Log task execution locations for the entire pipeline
                    if (slotProfiles != null && !slotProfiles.isEmpty()) {
                        log.info(
                                "Resource allocation for pipeline {} completed. Task execution locations:",
                                getPipelineFullName());
                        slotProfiles.forEach(
                                (taskLocation, slotProfile) -> {
                                    if (slotProfile != null) {
                                        log.info(
                                                "  Task [{}] will be executed on worker [{}], slotID [{}], resourceProfile [{}], sequence [{}], assigned [{}]",
                                                taskLocation,
                                                slotProfile.getWorker(),
                                                slotProfile.getSlotID(),
                                                slotProfile.getResourceProfile(),
                                                slotProfile.getSequence(),
                                                slotProfile.getOwnerJobID());
                                    }
                                });
                    }

                    updatePipelineState(PipelineStatus.DEPLOYING);
                } catch (Exception e) {
                    makePipelineFailing(e);
                }
                break;
            case DEPLOYING:
                deployCreated();
                if (areAllVerticesRunningOrFinished(coordinatorVertexList, physicalVertexList)) {
                    updatePipelineState(PipelineStatus.RUNNING);
                }
                break;
            case RUNNING:
                break;
            case FAILING:
            case CANCELING:
                coordinatorVertexList.forEach(
                        task -> {
                            task.startPhysicalVertex();
                            task.cancel();
                        });

                physicalVertexList.forEach(
                        task -> {
                            task.startPhysicalVertex();
                            task.cancel();
                        });
                break;
            case FAILED:
            case CANCELED:
                if (checkNeedRestore(state) && prepareRestorePipeline()) {
                    jobMaster.releasePipelineResource(this);
                    restorePipeline();
                    return;
                }
                subPlanDone(state);
                stopSubPlanStateProcess();
                pipelineFuture.complete(
                        new PipelineExecutionState(pipelineId, state, errorByPhysicalVertex.get()));
                return;
            case FINISHED:
                subPlanDone(state);
                stopSubPlanStateProcess();
                pipelineFuture.complete(
                        new PipelineExecutionState(
                                pipelineId, getPipelineState(), errorByPhysicalVertex.get()));
                return;
            default:
                throw new IllegalArgumentException("Unknown Pipeline State: " + getPipelineState());
        }
    }

    public void makePipelineFailing(Throwable e) {
        errorByPhysicalVertex.compareAndSet(null, ExceptionUtils.getMessage(e));
        updatePipelineState(PipelineStatus.FAILING);
    }

    static boolean areAllVerticesRunningOrFinished(
            List<PhysicalVertex> coordinators, List<PhysicalVertex> tasks) {
        return coordinators.stream().allMatch(SubPlan::isRunningOrFinished)
                && tasks.stream().allMatch(SubPlan::isRunningOrFinished);
    }

    private static boolean isRunningOrFinished(PhysicalVertex vertex) {
        return ExecutionState.RUNNING.equals(vertex.getExecutionState())
                || ExecutionState.FINISHED.equals(vertex.getExecutionState());
    }
}
