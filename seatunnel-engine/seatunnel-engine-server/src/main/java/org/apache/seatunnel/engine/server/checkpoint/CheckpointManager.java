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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.tracing.MDCTracer;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointIDCounter;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.job.Job;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.api.Serializer;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeAfterCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeBeforeCheckpointOperation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.dag.execution.Pipeline;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;
import org.apache.seatunnel.engine.server.utils.CheckpointRestoreUtils;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Used to manage all checkpoints for a job.
 *
 * <p>Maintain the life cycle of the {@link CheckpointCoordinator} through the {@link
 * CheckpointPlan} and the status of the job.
 */
@Slf4j
public class CheckpointManager {

    private final Long jobId;

    private final NodeEngine nodeEngine;

    /**
     * key: the pipeline id of the job; <br>
     * value: the checkpoint coordinator of the pipeline;
     */
    private final Map<Integer, CheckpointCoordinator> coordinatorMap;

    /**
     * Pipelines that had already completed cleanly when the current savepoint was triggered.
     *
     * <p>A completed coordinator rejects {@code startSavepoint()} by contract, so the savepoint
     * fan-out skips it. The job-level savepoint-end check still has to count that pipeline as
     * satisfied, otherwise a terminal cleanup would treat the savepoint as incomplete and delete
     * the data written by the pipelines that did take one.
     */
    private volatile Set<Integer> completedPipelineIdsBeforeSavepoint = Collections.emptySet();

    /**
     * Pipelines that had already completed cleanly when the savepoint this job is restored from was
     * taken.
     *
     * <p>A savepoint only stores state for the pipelines that were still running: the fan-out skips
     * a cleanly completed pipeline, and a failed or cancelled one makes the savepoint fail. A
     * pipeline of a successfully savepointed job that has no savepoint state is therefore only
     * restored as finished when the savepoint recorded it with the durable completion marker
     * persisted by {@link #persistCompletedPipelineMarkers(Set)}; without that proof the restore
     * fails closed instead of running the pipeline again.
     */
    private final Set<Integer> completedPipelineIdsBeforeRestore = ConcurrentHashMap.newKeySet();

    private final CheckpointStorage checkpointStorage;

    private final CheckpointConfig checkpointConfig;

    private final JobMaster jobMaster;

    private final CheckpointMonitorService checkpointMonitorService;

    private final Serializer serializer = new ProtoStuffSerializer();

    public CheckpointManager(
            long jobId,
            boolean isRestoreJob,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            NodeEngine nodeEngine,
            JobMaster jobMaster,
            Map<Integer, CheckpointPlan> checkpointPlanMap,
            CheckpointConfig checkpointConfig,
            CheckpointStorage checkpointStorage,
            ExecutorService executorService,
            IMap<Object, Object> runningJobStateIMap,
            SeaTunnelEngineContext engineContext,
            CheckpointMonitorService checkpointMonitorService) {
        this(
                jobId,
                isRestoreJob,
                restoreMode,
                restoreSourceJobId,
                false,
                nodeEngine,
                jobMaster,
                checkpointPlanMap,
                checkpointConfig,
                checkpointStorage,
                executorService,
                runningJobStateIMap,
                engineContext,
                checkpointMonitorService);
    }

    /**
     * @param masterFailoverRestore true when the job is being restored after a master node
     *     switch/restart. The latest completed checkpoint of this job itself is preferred in that
     *     case, falling back to {@code restoreSourceJobId}/{@code restoreMode} only when this job
     *     has not completed any checkpoint yet.
     */
    public CheckpointManager(
            long jobId,
            boolean isRestoreJob,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            boolean masterFailoverRestore,
            NodeEngine nodeEngine,
            JobMaster jobMaster,
            Map<Integer, CheckpointPlan> checkpointPlanMap,
            CheckpointConfig checkpointConfig,
            CheckpointStorage checkpointStorage,
            ExecutorService executorService,
            IMap<Object, Object> runningJobStateIMap,
            SeaTunnelEngineContext engineContext,
            CheckpointMonitorService checkpointMonitorService) {
        this.jobId = jobId;
        this.nodeEngine = nodeEngine;
        this.jobMaster = jobMaster;
        this.checkpointStorage = checkpointStorage;
        this.checkpointConfig = checkpointConfig;
        this.checkpointMonitorService = checkpointMonitorService;
        CounterStateStore<String> checkpointCounterStore =
                engineContext.getStateStores().checkpointCounterStore();

        this.coordinatorMap =
                MDCTracer.tracing(checkpointPlanMap.values().parallelStream())
                        .map(
                                plan -> {
                                    StateStoreCheckpointIDCounter idCounter =
                                            new StateStoreCheckpointIDCounter(
                                                    jobId,
                                                    plan.getPipelineId(),
                                                    checkpointCounterStore);
                                    try {
                                        idCounter.start();
                                        PipelineState pipelineState = null;
                                        // Periodic checkpointing and a user-requested savepoint
                                        // are independent: a BATCH job without
                                        // 'checkpoint.interval' never checkpoints by itself, but a
                                        // stop-with-savepoint request is still stored by
                                        // CheckpointCoordinator#startSavepoint. The restore base
                                        // must therefore be loaded whenever checkpoint data can
                                        // exist for this job, not only when periodic checkpoints
                                        // are enabled; otherwise the stored savepoint and the
                                        // completion markers of finished sibling pipelines are
                                        // ignored and the restored job deploys them again. A
                                        // master switch also has to read a completion marker even
                                        // when periodic checkpointing is off, because finalization
                                        // stores that marker independently of the checkpoint
                                        // interval.
                                        boolean canRestoreCheckpointData =
                                                isRestoreJob
                                                        && (checkpointConfig.isCheckpointEnable()
                                                                || restoreSourceJobId != null
                                                                || masterFailoverRestore);
                                        if (canRestoreCheckpointData) {
                                            if (masterFailoverRestore) {
                                                pipelineState =
                                                        checkpointStorage
                                                                .getLatestCheckpointByJobIdAndPipelineId(
                                                                        String.valueOf(jobId),
                                                                        String.valueOf(
                                                                                plan
                                                                                        .getPipelineId()));
                                            }
                                            if (pipelineState == null
                                                    && restoreSourceJobId != null) {
                                                pipelineState =
                                                        getLatestCheckpointStateByType(
                                                                String.valueOf(restoreSourceJobId),
                                                                String.valueOf(
                                                                        plan.getPipelineId()),
                                                                restoreMode);
                                            }
                                            if (pipelineState != null) {
                                                long checkpointId = pipelineState.getCheckpointId();
                                                // A completed-point checkpoint carries the
                                                // pre-close
                                                // barrier id, which is not a counter position. It
                                                // is
                                                // the completion marker of a pipeline that already
                                                // finished, so it must not advance the counter (and
                                                // must not overflow it).
                                                if (checkpointId
                                                        < Barrier.PREPARE_CLOSE_BARRIER_ID) {
                                                    idCounter.setCount(checkpointId + 1);
                                                } else if (deserializeCheckpoint(pipelineState)
                                                                .getCheckpointType()
                                                        == CheckpointType.COMPLETED_POINT_TYPE) {
                                                    // The loaded state is the durable completion
                                                    // marker of a pipeline that finished cleanly
                                                    // before a savepoint. On a master switch the
                                                    // marker is found through this job's own
                                                    // namespace instead of the savepoint source, so
                                                    // the skip decision has to be rebuilt from it:
                                                    // otherwise the restored job deploys the
                                                    // finished sibling again and a later savepoint
                                                    // includes it.
                                                    completedPipelineIdsBeforeRestore.add(
                                                            plan.getPipelineId());
                                                }
                                                log.info(
                                                        "pipeline({}) restore with {} on checkpointId({})",
                                                        plan.getPipelineId(),
                                                        restoreMode,
                                                        checkpointId);
                                            } else if (restoreMode == RestoreMode.SAVEPOINT
                                                    && restoreSourceJobId != null
                                                    && savepointSourceHasStoredState(
                                                            restoreSourceJobId)) {
                                                // The savepoint holds no state for this pipeline.
                                                // That
                                                // is only valid for a pipeline that finished
                                                // cleanly
                                                // before the savepoint, which the savepoint fan-out
                                                // recorded with a durable completion marker.
                                                // Anything
                                                // else is unexplained state loss and must not be
                                                // restored as a fresh pipeline: that would replay
                                                // data
                                                // the source job already delivered.
                                                // A source job that stores no checkpoint at all
                                                // cannot explain any state loss either way, so the
                                                // guard is not applied to that degenerate input.
                                                if (!markPipelineCompletedBeforeSavepoint(
                                                        restoreSourceJobId, plan.getPipelineId())) {
                                                    throw new IllegalStateException(
                                                            String.format(
                                                                    "No savepoint state was found"
                                                                            + " for pipeline %s of"
                                                                            + " savepoint source job"
                                                                            + " %s, and no durable"
                                                                            + " completion proof"
                                                                            + " exists; refusing to"
                                                                            + " restore it as a new"
                                                                            + " pipeline.",
                                                                    plan.getPipelineId(),
                                                                    restoreSourceJobId));
                                                }
                                            }
                                        }
                                        return new CheckpointCoordinator(
                                                this,
                                                checkpointStorage,
                                                checkpointConfig,
                                                jobId,
                                                plan,
                                                idCounter,
                                                pipelineState,
                                                executorService,
                                                runningJobStateIMap,
                                                isRestoreJob,
                                                checkpointMonitorService);
                                    } catch (Exception e) {
                                        ExceptionUtil.sneakyThrow(e);
                                    }
                                    throw new RuntimeException("Never throw here.");
                                })
                        .collect(
                                Collectors.toMap(
                                        CheckpointCoordinator::getPipelineId, Function.identity()));
    }

    private PipelineState getLatestCheckpointStateByType(
            String sourceJobId, String pipelineId, RestoreMode restoreMode) throws Exception {
        if (restoreMode == null || !restoreMode.isRestore()) {
            return checkpointStorage.getLatestCheckpointByJobIdAndPipelineId(
                    sourceJobId, pipelineId);
        }
        List<PipelineState> pipelineStates =
                checkpointStorage.getCheckpointsByJobIdAndPipelineId(sourceJobId, pipelineId);
        return pipelineStates.stream()
                .filter(
                        state ->
                                CheckpointRestoreUtils.matchesRestoreCheckpointType(
                                        deserializeCheckpoint(state).getCheckpointType(),
                                        restoreMode))
                .max(Comparator.comparingLong(PipelineState::getCheckpointId))
                .orElse(null);
    }

    /**
     * Returns whether the savepoint source job stores at least one checkpoint.
     *
     * <p>A restore can only classify a pipeline missing from the savepoint when the savepoint
     * itself has state. A source job that stores no checkpoint at all gives no evidence that any
     * pipeline state was lost, so the fail-closed guard must not turn that degenerate input into a
     * hard restore failure; the pipeline is restored the way it was before the guard existed.
     *
     * @return whether the source job has at least one stored checkpoint
     */
    private boolean savepointSourceHasStoredState(Long sourceJobId) throws Exception {
        List<PipelineState> storedCheckpoints =
                checkpointStorage.getLatestCheckpoint(String.valueOf(sourceJobId));
        if (storedCheckpoints == null || storedCheckpoints.isEmpty()) {
            log.warn(
                    "savepoint source job {} stores no checkpoint; the missing savepoint state of this pipeline cannot be classified as unexplained state loss",
                    sourceJobId);
            return false;
        }
        return true;
    }

    /**
     * Records a pipeline of the savepoint source job that finished cleanly before that savepoint.
     *
     * <p>The savepoint fan-out skips only cleanly completed pipelines and a failed or cancelled
     * pipeline fails the request, so a successful savepoint has no state for a pipeline that is not
     * in the savepoint but did finish. The proof is the durable completion marker written by {@link
     * #persistCompletedPipelineMarkers(Set)}: the pipeline's final completed-point checkpoint. An
     * absent savepoint state without that marker is not explained and must not be restored.
     *
     * @return whether the missing savepoint state is explained by the durable marker
     */
    private boolean markPipelineCompletedBeforeSavepoint(Long sourceJobId, int pipelineId)
            throws Exception {
        PipelineState latestCheckpoint =
                checkpointStorage.getLatestCheckpointByJobIdAndPipelineId(
                        String.valueOf(sourceJobId), String.valueOf(pipelineId));
        if (latestCheckpoint == null) {
            return false;
        }
        if (deserializeCheckpoint(latestCheckpoint).getCheckpointType()
                != CheckpointType.COMPLETED_POINT_TYPE) {
            return false;
        }
        completedPipelineIdsBeforeRestore.add(pipelineId);
        log.info(
                "pipeline({}) completed cleanly before the savepoint it is restored from; the restored job will not deploy it again",
                pipelineId);
        return true;
    }

    /**
     * Returns whether the pipeline had already completed cleanly when the savepoint this job is
     * restored from was taken, so the restored job must not run it again.
     */
    public boolean isCompletedBeforeRestore(int pipelineId) {
        return completedPipelineIdsBeforeRestore.contains(pipelineId);
    }

    private CompletedCheckpoint deserializeCheckpoint(PipelineState pipelineState) {
        try {
            return serializer.deserialize(pipelineState.getStates(), CompletedCheckpoint.class);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Trigger savepoints and return futures that complete when the pending savepoint checkpoints
     * are acknowledged.
     */
    @SuppressWarnings("unchecked")
    public PassiveCompletableFuture<CompletedCheckpoint>[] triggerSavePoints()
            throws CheckpointException {
        return MDCTracer.tracing(selectSavepointCoordinators().values().stream().parallel())
                .map(CheckpointCoordinator::startSavepoint)
                .toArray(PassiveCompletableFuture[]::new);
    }

    /**
     * Trigger savepoints and return futures that complete after every checkpoint coordinator
     * reaches a stable terminal state.
     */
    @SuppressWarnings("unchecked")
    public PassiveCompletableFuture<CheckpointCoordinatorState>[] triggerSavePointsAndWaitComplete()
            throws CheckpointException {
        return MDCTracer.tracing(selectSavepointCoordinators().values().stream().parallel())
                .map(CheckpointCoordinator::startSavepointAndWaitComplete)
                .toArray(PassiveCompletableFuture[]::new);
    }

    /**
     * Selects the coordinators that take part in a savepoint request of this job and records the
     * pipelines the request skips.
     *
     * <p>A pipeline can finish while its siblings are still running, which keeps the job RUNNING.
     * Its coordinator is cleanly completed and rejects {@code startSavepoint()} with {@code
     * CHECKPOINT_COORDINATOR_SHUTDOWN} by contract, so it must not take part in the fan-out:
     * otherwise one cleanly finished pipeline turns a legitimate savepoint of the remaining
     * pipelines into a job-level failure that force-stops them. A failed or cancelled pipeline is
     * deliberately not skipped: it still has to make the request fail.
     *
     * <p>A skipped pipeline has no savepoint state, so its final completed-point checkpoint is
     * persisted as the durable explanation of that absence. A restore accepts the missing state
     * only when that proof exists.
     *
     * @return the coordinators that have to take part in the request
     */
    @VisibleForTesting
    Map<Integer, CheckpointCoordinator> selectSavepointCoordinators() throws CheckpointException {
        Map<Integer, CheckpointCoordinator> activeCoordinators = activeCoordinatorsForSavepoint();
        if (activeCoordinators.isEmpty()) {
            // Every pipeline already ended cleanly, so this request cannot produce a savepoint
            // and the caller reports it as a failure. Do not publish a skip set or durable
            // markers: they would claim a savepoint that never happened and make
            // isSavePointEnd() report a completed savepoint, which keeps the job's checkpoint
            // data alive through terminal cleanup.
            completedPipelineIdsBeforeSavepoint = Collections.emptySet();
            return activeCoordinators;
        }
        Set<Integer> completedPipelineIds = new HashSet<>(coordinatorMap.keySet());
        completedPipelineIds.removeAll(activeCoordinators.keySet());
        completedPipelineIdsBeforeSavepoint = completedPipelineIds;
        try {
            ExceptionUtil.sneaky(() -> persistCompletedPipelineMarkers(completedPipelineIds));
        } catch (Exception e) {
            // The markers are written before any active coordinator starts a barrier, so this
            // request can still be retried. It must not leave the skip set behind: isSavePointEnd()
            // would then report a completed savepoint for a job that keeps running. The rethrow is
            // the terminal statement of this block: sneakyThrow never returns, so the caller of
            // this method sees the original storage failure.
            completedPipelineIdsBeforeSavepoint = Collections.emptySet();
            ExceptionUtil.sneakyThrow(e);
        }
        return activeCoordinators;
    }

    /**
     * Persists the durable completion proof of the pipelines a savepoint skips.
     *
     * <p>The regular checkpoint finalization never writes a completed-point checkpoint, so a
     * pipeline that finished cleanly has no record explaining why a savepoint does not contain its
     * state. Writing its final checkpoint under this job makes that explanation durable: {@link
     * #markPipelineCompletedBeforeSavepoint(Long, int)} accepts the missing savepoint state only
     * when this proof exists, so a restore never runs such a pipeline again on a guess.
     *
     * @param pipelineIds pipelines the savepoint fan-out skips
     */
    @VisibleForTesting
    void persistCompletedPipelineMarkers(Set<Integer> pipelineIds) throws Exception {
        for (Integer pipelineId : pipelineIds) {
            CheckpointCoordinator coordinator = coordinatorMap.get(pipelineId);
            if (coordinator == null) {
                continue;
            }
            CompletedCheckpoint completedCheckpoint = coordinator.getLatestCompletedCheckpoint();
            if (completedCheckpoint == null
                    || completedCheckpoint.getCheckpointType()
                            != CheckpointType.COMPLETED_POINT_TYPE) {
                continue;
            }
            checkpointStorage.storeCheckPoint(
                    PipelineState.builder()
                            .jobId(String.valueOf(jobId))
                            .pipelineId(pipelineId)
                            .checkpointId(completedCheckpoint.getCheckpointId())
                            .states(serializer.serialize(completedCheckpoint))
                            .build());
            log.info(
                    "persisted the completion marker of pipeline({}) that finished before this savepoint, job id: {}",
                    pipelineId,
                    jobId);
        }
    }

    /**
     * Selects the coordinators that have to take part in a savepoint request.
     *
     * <p>Only a pipeline that completed without error can be skipped: it already ended and its
     * coordinator rejects a savepoint by contract. A pipeline that failed or was cancelled may also
     * have a final checkpoint, but it must still take part so the savepoint is reported as failed
     * instead of silently succeeding. The returned map is empty when every pipeline already ended
     * cleanly, and the caller has to report that request as a non-success.
     */
    static Map<Integer, CheckpointCoordinator> savepointCoordinators(
            Map<Integer, CheckpointCoordinator> coordinators) {
        return coordinators.entrySet().stream()
                .filter(entry -> !entry.getValue().isCleanlyCompleted())
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    /**
     * Coordinators that take part in a savepoint request of this job, excluding the pipelines that
     * already completed cleanly before the savepoint this job was restored from.
     */
    private Map<Integer, CheckpointCoordinator> activeCoordinatorsForSavepoint()
            throws CheckpointException {
        waitPipelinesFinishingCleanCompletion();
        Map<Integer, CheckpointCoordinator> activeCoordinators =
                savepointCoordinators(coordinatorMap);
        completedPipelineIdsBeforeRestore.forEach(activeCoordinators::remove);
        return activeCoordinators;
    }

    /**
     * Bounded wait budget of {@link #waitPipelinesFinishingCleanCompletion()}. The completion
     * notification is a subtask RPC fan-out that settles in milliseconds normally; the budget only
     * caps the savepoint decision when a worker stall keeps the finalization in flight.
     */
    private static final long SAVEPOINT_FINALIZATION_WAIT_MILLIS = 30_000L;

    /**
     * Waits for pipelines whose natural-completion checkpoint is in flight or published but whose
     * completion notification is still in flight, so the fan-out decides on the settled outcome.
     *
     * <p>Before the checkpoint is published {@code isCompleted()} is still {@code false} although a
     * completed-point checkpoint is in flight; after publication {@code isCompleted()} is {@code
     * true} while {@code isCleanlyCompleted()} is not. In both phases the coordinator would reject
     * the savepoint request although the pipeline is about to end {@code FINISHED}, and the healthy
     * siblings that already suspended would drag the job into the force-stop path. Waiting closes
     * both windows:
     *
     * <ul>
     *   <li>a pipeline that ends {@code FINISHED} settles {@code cleanlyCompleted} and is skipped
     *       by the regular filter;
     *   <li>a pipeline whose finalization ends {@code FAILED} fails the request here, before any
     *       sibling barrier is issued, so the job is restored to {@code RUNNING} and the caller
     *       gets the original failure;
     *   <li>a wait that times out keeps today's semantics: the pipeline takes part and its
     *       rejection is reported through the ordinary savepoint failure path.
     * </ul>
     */
    private void waitPipelinesFinishingCleanCompletion() throws CheckpointException {
        for (Map.Entry<Integer, CheckpointCoordinator> entry : coordinatorMap.entrySet()) {
            CheckpointCoordinator coordinator = entry.getValue();
            if ((!coordinator.isCompleted() && !coordinator.hasPendingCompletedCheckpoint())
                    || coordinator.isCleanlyCompleted()) {
                continue;
            }
            log.info(
                    "pipeline({}) of job {} is finishing its final checkpoint while a savepoint"
                            + " is requested, waiting for the settled outcome",
                    entry.getKey(),
                    jobId);
            boolean settledCleanly =
                    coordinator.awaitCleanCompletion(SAVEPOINT_FINALIZATION_WAIT_MILLIS);
            if (!settledCleanly) {
                log.warn(
                        "pipeline({}) of job {} did not settle its finalization within {}ms,"
                                + " the savepoint fan-out proceeds with the ordinary rejection"
                                + " semantics",
                        entry.getKey(),
                        jobId,
                        SAVEPOINT_FINALIZATION_WAIT_MILLIS);
            }
        }
    }

    public void reportedPipelineRunning(int pipelineId, boolean alreadyStarted) {
        log.debug(
                "reported pipeline running stack: {}",
                Arrays.toString(Thread.currentThread().getStackTrace()));
        getCheckpointCoordinator(pipelineId).restoreCoordinator(alreadyStarted);
        if (!alreadyStarted && checkpointMonitorService != null) {
            checkpointMonitorService.onPipelineRestored(jobId, pipelineId);
        }
    }

    protected void handleCheckpointError(int pipelineId, boolean neverRestore) {
        jobMaster.handleCheckpointError(pipelineId, neverRestore);
    }

    private CheckpointCoordinator getCheckpointCoordinator(TaskLocation taskLocation) {
        return getCheckpointCoordinator(taskLocation.getPipelineId());
    }

    public void reportCheckpointErrorFromTask(TaskLocation taskLocation, String errorMsg) {
        getCheckpointCoordinator(taskLocation).reportCheckpointErrorFromTask(errorMsg);
    }

    public CheckpointCoordinator getCheckpointCoordinator(int pipelineId) {
        CheckpointCoordinator coordinator = coordinatorMap.get(pipelineId);
        if (coordinator == null) {
            throw new RuntimeException(
                    String.format("The checkpoint coordinator(%s) don't exist", pipelineId));
        }
        return coordinator;
    }

    /**
     * Called by the {@link Task}. <br>
     * used by Task to report the {@link SeaTunnelTaskState} of the state machine.
     */
    public void reportedTask(TaskReportStatusOperation reportStatusOperation) {
        // task address may change during restore.
        log.debug(
                "reported task({}) status {}",
                reportStatusOperation.getLocation().getTaskID(),
                reportStatusOperation.getStatus());
        getCheckpointCoordinator(reportStatusOperation.getLocation())
                .reportedTask(reportStatusOperation);
    }

    /**
     * Called by the {@link SourceSplitEnumeratorTask}. <br>
     * used by SourceSplitEnumeratorTask to tell CheckpointCoordinator pipeline will trigger close
     * barrier by SourceSplitEnumeratorTask.
     */
    public void readyToClose(TaskLocation taskLocation) {
        getCheckpointCoordinator(taskLocation).readyToClose(taskLocation);
    }

    /**
     * Called by the {@link SourceSplitEnumeratorTask}. <br>
     * used by SourceSplitEnumeratorTask to tell CheckpointCoordinator pipeline will trigger close
     * barrier of idle task by SourceSplitEnumeratorTask.
     */
    public void readyToCloseIdleTask(TaskLocation taskLocation) {
        getCheckpointCoordinator(taskLocation).readyToCloseIdleTask(taskLocation);
    }

    /**
     * Called by the JobMaster. <br>
     * Listen to the {@link PipelineStatus} of the {@link Pipeline}, which is used to shut down the
     * running {@link CheckpointIDCounter} at the end of the pipeline.
     */
    public CompletableFuture<Void> listenPipeline(int pipelineId, PipelineStatus pipelineStatus) {
        return getCheckpointCoordinator(pipelineId)
                .getCheckpointIdCounter()
                .shutdown(pipelineStatus);
    }

    /**
     * Called by the JobMaster. <br>
     * Listen to the {@link JobStatus} of the {@link Job}.
     */
    public void clearCheckpointIfNeed(JobStatus jobStatus) {
        if (checkpointConfig.isCheckpointEnable()
                && (jobStatus == JobStatus.FINISHED || jobStatus == JobStatus.CANCELED)
                && !isSavePointEnd()) {
            if (jobStatus == JobStatus.CANCELED && checkpointConfig.isRetainAfterJobCancelled()) {
                log.info(
                        "Job {} has retain-after-job-cancelled enabled, retaining checkpoint data",
                        jobId);
            } else {
                checkpointStorage.deleteCheckpoint(jobId + "");
            }
        }
        if (checkpointMonitorService != null
                && (jobStatus == JobStatus.FINISHED || jobStatus == JobStatus.CANCELED)) {
            checkpointMonitorService.cleanupJob(jobId);
        }
    }

    /**
     * Called by the JobMaster. <br>
     * Returns whether the pipeline has completed; No need to deploy/restore the {@link SubPlan} if
     * the pipeline has been completed;
     */
    public boolean isCompletedPipeline(int pipelineId) {
        return getCheckpointCoordinator(pipelineId).isNoErrorCompleted();
    }

    /**
     * Called by the {@link Task}. <br>
     * used for the ack of the checkpoint, including the state snapshot of all {@link Action} within
     * the {@link Task}.
     */
    public void acknowledgeTask(TaskAcknowledgeOperation ackOperation) {
        log.debug("checkpoint manager received ack {}", ackOperation.getTaskLocation());
        CheckpointCoordinator coordinator =
                getCheckpointCoordinator(ackOperation.getTaskLocation());
        if (coordinator.isCompleted()) {
            log.info(
                    "The checkpoint coordinator({}) is completed",
                    ackOperation.getTaskLocation().getPipelineId());
            return;
        }
        coordinator.acknowledgeTask(ackOperation);
    }

    public void triggerSchemaChangeBeforeCheckpoint(
            TriggerSchemaChangeBeforeCheckpointOperation operation) {
        log.debug(
                "checkpoint manager received schema-change-before checkpoint operation {}",
                operation.getTaskLocation());
        CheckpointCoordinator coordinator = getCheckpointCoordinator(operation.getTaskLocation());
        if (coordinator.isCompleted()) {
            log.info(
                    "The checkpoint coordinator({}) is completed",
                    operation.getTaskLocation().getPipelineId());
            return;
        }

        coordinator.scheduleSchemaChangeBeforeCheckpoint();
    }

    public void triggerSchemaChangeAfterCheckpoint(
            TriggerSchemaChangeAfterCheckpointOperation operation) {
        log.debug(
                "checkpoint manager received schema-change-after checkpoint operation {}",
                operation.getTaskLocation());
        CheckpointCoordinator coordinator = getCheckpointCoordinator(operation.getTaskLocation());
        if (coordinator.isCompleted()) {
            log.info(
                    "The checkpoint coordinator({}) is completed",
                    operation.getTaskLocation().getPipelineId());
            return;
        }

        coordinator.scheduleSchemaChangeAfterCheckpoint();
    }

    public boolean isSavePointEnd() {
        if (coordinatorMap.isEmpty()) {
            return false;
        }
        // A pipeline that finished before the savepoint was triggered has no savepoint of its
        // own and never will; it counts as satisfied because it was already complete when the
        // savepoint started. Pipelines that took part still have to end with a savepoint.
        return coordinatorMap.entrySet().stream()
                .allMatch(
                        entry ->
                                entry.getValue().isEndOfSavePoint()
                                        || completedPipelineIdsBeforeSavepoint.contains(
                                                entry.getKey()));
    }

    public boolean isPipelineSavePointEnd(PipelineLocation pipelineLocation) {
        return coordinatorMap.get(pipelineLocation.getPipelineId()).isEndOfSavePoint();
    }

    protected InvocationFuture<?> sendOperationToMemberNode(TaskOperation operation) {
        log.debug(
                "Send Operation : "
                        + operation.getClass().getSimpleName()
                        + " to "
                        + jobMaster.queryTaskGroupAddress(
                                operation.getTaskLocation().getTaskGroupLocation())
                        + " for task group:"
                        + operation.getTaskLocation().getTaskGroupLocation());
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine,
                operation,
                jobMaster.queryTaskGroupAddress(
                        operation.getTaskLocation().getTaskGroupLocation()));
    }

    /**
     * Call By JobMaster If all the tasks canceled or some task failed, JobMaster will call this
     * method to cancel checkpoint coordinator.
     *
     * @param pipelineId
     * @return
     */
    public PassiveCompletableFuture<CheckpointCoordinatorState> cancelCheckpoint(int pipelineId) {
        return getCheckpointCoordinator(pipelineId).cancelCheckpoint();
    }

    /**
     * Call By JobMaster If all the tasks is finished, JobMaster will call this method to wait
     * checkpoint coordinator complete.
     *
     * @param pipelineId
     * @return
     */
    public PassiveCompletableFuture<CheckpointCoordinatorState> waitCheckpointCoordinatorComplete(
            int pipelineId) {
        return getCheckpointCoordinator(pipelineId).waitCheckpointCoordinatorComplete();
    }
}
