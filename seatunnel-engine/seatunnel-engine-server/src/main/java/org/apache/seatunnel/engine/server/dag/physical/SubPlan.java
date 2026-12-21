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
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import com.hazelcast.map.IMap;
import lombok.Data;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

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

    /**
     * How long a restore backoff may sleep before re-checking whether the restore was revoked.
     *
     * <p>Bounded so a revocation that does not call {@link #cancelPipeline()} (force stop, a
     * checkpoint error) is noticed quickly instead of after the whole {@code
     * job.retry.interval.seconds}.
     */
    private static final long RESTORE_BACKOFF_POLL_MILLIS = 200L;

    private final ExecutorService executorService;

    private JobMaster jobMaster;

    private PassiveCompletableFuture<Void> reSchedulerPipelineFuture;

    private AtomicInteger pipelineRestoreNum;

    private final Object restoreLock = new Object();

    /**
     * Monotonic timestamp of the moment the pipeline entered its current restore backoff, or 0 when
     * no backoff has run yet.
     *
     * <p>Recorded by the engine itself at the start of {@link #awaitRestoreBackoff()}, so an
     * observer does not have to sample its own clock after it noticed the restore counter. Such a
     * sample is late by an unbounded observation latency, which would let a cancel issued after the
     * backoff had already expired satisfy an assertion that is supposed to prove the cancel
     * interrupted the backoff.
     */
    private final AtomicLong restoreBackoffEntryNanos = new AtomicLong();

    /** @return the monotonic timestamp of the last restore backoff entry, 0 when no backoff ran */
    public long getRestoreBackoffEntryNanos() {
        return restoreBackoffEntryNanos.get();
    }

    /**
     * Whether this pipeline currently waits out its restore backoff.
     *
     * <p>Reads and writes happen only while holding the SubPlan monitor: the waiter sets it before
     * entering {@link Object#wait()} and clears it after regaining the monitor, and every reader
     * runs inside synchronized {@link #stateProcess()}. The flag is what tells a re-entrant
     * stateProcess - a vertex-end callback that lands while the waiter released the monitor - that
     * a backoff-then-restore cycle is already in flight.
     */
    private boolean restoreBackoffInFlight = false;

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

    public boolean canRestorePipeline() {
        return jobMaster.isNeedRestore() && getPipelineRestoreNum() < pipelineMaxRestoreNum;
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

            // A backoff-then-restore cycle has already reset the pipeline to CREATED and owns
            // its next transition. Vertex callbacks from the previous attempt and plan startup
            // can still arrive while the waiter has released the monitor; reject their stale
            // FAILING/FAILED/FINISHED and premature SCHEDULED transitions before they mutate the
            // map. A cancellation-driven CANCELED transition is authoritative and must still be
            // processed below. A forced stop during DOING_SAVEPOINT only revokes the restore; the
            // pipeline must still end with the failure that started it, so an unrequested CANCELED
            // must not replace the terminal state either.
            if (restoreBackoffInFlight
                    && PipelineStatus.CREATED.equals(current)
                    && (targetState == PipelineStatus.SCHEDULED
                            || targetState == PipelineStatus.FAILING
                            || targetState == PipelineStatus.FAILED
                            || targetState == PipelineStatus.FINISHED
                            || (targetState == PipelineStatus.CANCELED
                                    && !cancelRequested
                                    && !PipelineStatus.CANCELING.equals(current)))) {
                log.info(
                        "{} waits out its restore backoff; ignore stale transition from {} to {}",
                        pipelineFullName,
                        current,
                        targetState);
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

    public synchronized void cancelPipeline() {
        // Record the request before cancelCheckpointCoordinator() can block, so the
        // failed-task callback and the end-state computation honor this cancel even though
        // the pipeline state has not left RUNNING yet (#12353).
        markCancelRequested();
        // Wake a restore that is sleeping out its retry backoff in awaitRestoreBackoff(): the
        // cancellation must not wait for job.retry.interval.seconds to expire, and the woken
        // restore has to observe cancelRequested instead of deploying another attempt.
        notifyAll();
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

        coordinatorVertexList.forEach(PhysicalVertex::resetForRestore);

        physicalVertexList.forEach(PhysicalVertex::resetForRestore);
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
                reset();
                jobMaster.getCheckpointManager().reportedPipelineRunning(pipelineId, false);
                jobMaster.getPhysicalPlan().addPipelineEndCallback(this);
                log.info(
                        "Wait {}s and then restore the pipeline {}",
                        pipelineRestoreIntervalSeconds,
                        getPipelineFullName());
            } catch (Throwable e) {
                if (this.currPipelineStatus.isEndState()) {
                    // restore failed
                    return false;
                }
                jobMaster.getPhysicalPlan().addPipelineEndCallback(this);
                return true;
            }
        }
        // The backoff must be waited out holding neither lock. wait() releases the SubPlan
        // monitor (so cancelPipeline() is not blocked for the whole interval), but restoreLock
        // would stay held: a stateProcess that re-enters the FAILED/CANCELED case while this
        // waiter sleeps would then block acquiring restoreLock, while this waiter needs the
        // SubPlan monitor to return from wait(). That lock-order inversion deadlocked
        // ClusterFaultToleranceTwoPipelineIT (job stuck RUNNING), so the wait runs outside
        // restoreLock and re-entrant prepares are refused by restoreBackoffInFlight instead.
        restoreBackoffInFlight = true;
        try {
            awaitRestoreBackoff();
        } finally {
            restoreBackoffInFlight = false;
        }
        return true;
    }

    /**
     * Sleeps out the {@code job.retry.interval.seconds} backoff before a pipeline restore.
     *
     * <p>The backoff must not hold the SubPlan monitor: {@link #cancelPipeline()} is {@code
     * synchronized} on this object and, on the previous straight {@code Thread.sleep} version, a
     * cancel request issued during the backoff blocked on the monitor for the whole remaining
     * interval. The blocked cancel could not mark the pipeline as canceled either, so when the
     * sleep finally ended the restore path allocated fresh slots and deployed another attempt of a
     * job that the user had already canceled, and only afterwards did the waiting cancel tear that
     * attempt down.
     *
     * <p>{@link Object#wait(long)} is the right primitive here because {@code stateProcess()} (the
     * only caller) already holds this monitor: waiting releases it for the duration of the pause,
     * letting the cancel thread run {@link #cancelPipeline()} and update the pipeline state to
     * {@code CANCELING}. The caller must therefore still hold the SubPlan monitor; {@link
     * #cancelPipeline()} wakes this wait through {@link Object#notifyAll()} so a cancellation does
     * not have to wait for the pause to expire, and the wait is bounded anyway so a revocation
     * coming from a path that does not touch the pipeline monitor (force stop or a checkpoint
     * error) is noticed within {@link #RESTORE_BACKOFF_POLL_MILLIS}. The caller must NOT hold
     * {@code restoreLock}: the wait releases only the SubPlan monitor, and holding restoreLock
     * across it re-introduces a lock-order inversion against the re-entrant stateProcess paths.
     *
     * <p>Returns normally whether the pause expired or the restore was revoked; the caller decides
     * what to do with {@link #isRestoreRevoked()}.
     */
    private void awaitRestoreBackoff() {
        long entryNanos = System.nanoTime();
        restoreBackoffEntryNanos.set(entryNanos);
        long deadlineNanos = entryNanos + TimeUnit.SECONDS.toNanos(pipelineRestoreIntervalSeconds);
        while (!isRestoreRevoked()) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                return;
            }
            long waitMillis =
                    Math.min(
                            RESTORE_BACKOFF_POLL_MILLIS,
                            TimeUnit.NANOSECONDS.toMillis(remainingNanos));
            try {
                wait(Math.max(1L, waitMillis));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        // The loop falls through only on revocation: expiry and interruption return inside it.
        // Log what is actually left of the interval, not the configured interval itself.
        long remainingBackoffSeconds =
                TimeUnit.NANOSECONDS.toSeconds(Math.max(0L, deadlineNanos - System.nanoTime()));
        log.info(
                "Skip the remaining {}s restore backoff of {}, because the restore has been revoked"
                        + " (cancelRequested={}, needRestore={}, running={})",
                remainingBackoffSeconds,
                getPipelineFullName(),
                cancelRequested,
                jobMaster.isNeedRestore(),
                isRunning);
    }

    /**
     * Whether a restore that was already authorized must no longer run.
     *
     * <p>A cancel request (normal cancel or force stop) sets the job's {@code needRestore} flag to
     * false before it reaches this pipeline, and a pipeline whose state process was stopped is
     * already terminal. In all of those cases the revoking path owns the terminal transition, so
     * the restore must not allocate slots or deploy tasks.
     */
    private boolean isRestoreRevoked() {
        return cancelRequested || !jobMaster.isNeedRestore() || !isRunning;
    }

    /**
     * Ends a pipeline whose restore was authorized but revoked during its backoff.
     *
     * <p>A forced stop during DOING_SAVEPOINT such as a failed savepoint calls {@link
     * #forceStopPipeline()} and clears the job's needRestore flag. The reset tasks are cancelled,
     * but the pipeline itself must still end with the failure that started the restore, so the job
     * reports FAILED instead of CANCELED. Only an actual job cancellation ends it as CANCELED.
     *
     * @param failedState the terminal state the pipeline reached before the restore was prepared
     * @param failure the pipeline error recorded before the restore reset it
     */
    private void abandonRestore(PipelineStatus failedState, String failure) {
        PipelineStatus endState =
                JobStatus.CANCELING.equals(jobMaster.getJobStatus())
                        ? PipelineStatus.CANCELED
                        : failedState;
        log.info(
                "{} no longer needs restore, ending it as {} instead of restarting it",
                pipelineFullName,
                endState);
        errorByPhysicalVertex.compareAndSet(null, failure);
        updatePipelineState(endState);
    }

    /** restore the pipeline when pipeline failed or canceled by error. */
    public void restorePipeline() {
        try {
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
        coordinatorVertexList.forEach(PhysicalVertex::finishFromCompletedCheckpoint);
        physicalVertexList.forEach(PhysicalVertex::finishFromCompletedCheckpoint);
    }

    /** restore the pipeline state after new Master Node active */
    public synchronized void restorePipelineState() {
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
        } else if (PipelineStatus.RUNNING.equals(getPipelineState())) {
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
                coordinatorVertexList.forEach(
                        task -> {
                            if (task.getExecutionState().equals(ExecutionState.CREATED)) {
                                task.startPhysicalVertex();
                                task.makeTaskGroupDeploy();
                            }
                        });

                physicalVertexList.forEach(
                        task -> {
                            if (task.getExecutionState().equals(ExecutionState.CREATED)) {
                                task.startPhysicalVertex();
                                task.makeTaskGroupDeploy();
                            }
                        });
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
                if (restoreBackoffInFlight) {
                    if (!PipelineStatus.CANCELED.equals(state)) {
                        log.info(
                                "{} waits out its restore backoff; skip the stale terminal state {}"
                                        + " after its transition was rejected",
                                getPipelineFullName(),
                                state);
                        return;
                    }
                    // Cancellation became terminal while the restore was waiting: that transition
                    // is authoritative, so still run the normal terminal cleanup and complete the
                    // pipeline future instead of leaving it in CANCELED without a consumer.
                    log.info(
                            "{} reached CANCELED while its restore backoff was in flight;"
                                    + " completing terminal bookkeeping",
                            getPipelineFullName());
                } else if (checkNeedRestore(state)) {
                    // Restoring resets the error; keep it in case the restore is abandoned.
                    String failure = errorByPhysicalVertex.get();
                    if (prepareRestorePipeline()) {
                        if (isRestoreRevoked()) {
                            if (isRunning) {
                                abandonRestore(state, failure);
                            }
                            return;
                        }
                        jobMaster.releasePipelineResource(this);
                        jobMaster.preApplyResources(this);
                        restorePipeline();
                        return;
                    }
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
