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
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.Checkpoint;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointIDCounter;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.serializer.api.Serializer;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointBarrierTriggerOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.Getter;
import lombok.NonNull;
import lombok.SneakyThrows;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.seatunnel.engine.common.utils.ExceptionUtil.sneakyThrow;
import static org.apache.seatunnel.engine.core.checkpoint.CheckpointType.CHECKPOINT_TYPE;
import static org.apache.seatunnel.engine.core.checkpoint.CheckpointType.SAVEPOINT_TYPE;
import static org.apache.seatunnel.engine.server.checkpoint.CheckpointPlan.COORDINATOR_INDEX;
import static org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState.READY_START;

/**
 * Used to coordinate all checkpoints of a pipeline.
 *
 * <p>Generate and coordinate {@link Checkpoint} with a checkpoint plan
 */
public class CheckpointCoordinator {
    private static final Logger LOG = LoggerFactory.getLogger(CheckpointCoordinator.class);

    private final long jobId;

    private final int pipelineId;

    private final CheckpointManager checkpointManager;

    private final CheckpointStorage checkpointStorage;

    @Getter private final CheckpointIDCounter checkpointIdCounter;

    private final transient Serializer serializer;

    /**
     * All tasks in this pipeline. <br>
     * key: the task id; <br>
     * value: the parallelism of the task;
     */
    private final Map<Long, Integer> pipelineTasks;

    /**
     * Current parallelism of every action in this pipeline, keyed by {@link ActionStateKey}.
     *
     * <p>Used exclusively by the checkpoint-state remap in {@link #restoreTaskState(TaskLocation)}.
     * It is intentionally kept separate from {@link #pipelineTasks}: that map is keyed by {@link
     * TaskLocation#getTaskVertexId()}, which encodes the subtask's own parallelism index and is
     * therefore unique per subtask (see the {@link TaskLocation} constructor), so grouping by it
     * can never recover how many subtasks currently run a given action. See {@link
     * #getActionParallelism(Map)} for how this is derived instead.
     */
    private final Map<ActionStateKey, Integer> actionParallelism;

    private final Map<Long, SeaTunnelTaskState> pipelineTaskStatus;

    private final CheckpointPlan plan;

    /**
     * Tracks source (starting) subtasks that have finished emitting data and are ready to close,
     * but are waiting for the final checkpoint barrier before actual termination.
     *
     * <p>This collection is used to determine when all starting subtasks have reached a safe close
     * point so that a final checkpoint can be triggered.
     */
    private final Set<TaskLocation> readyToCloseStartingTask;

    /**
     * Tracks source subtasks that are currently in an idle (no-data) state and have indicated
     * readiness to close.
     *
     * <p>Idle tasks may not actively emit records but must still participate in checkpoint
     * coordination to ensure consistent termination semantics.
     */
    private final Set<TaskLocation> readyToCloseIdleTask;

    /**
     * Tracks idle subtasks that have fully completed their close procedure.
     *
     * <p>This collection is used as a coordination barrier to ensure all idle tasks are properly
     * shut down before the checkpoint coordinator transitions to a completed or suspended state.
     */
    @Getter private final Set<TaskLocation> closedIdleTask;

    private final ConcurrentHashMap<Long, PendingCheckpoint> pendingCheckpoints;

    private final ArrayDeque<String> completedCheckpointIds;

    private volatile CompletedCheckpoint latestCompletedCheckpoint = null;

    private final CheckpointConfig coordinatorConfig;

    private transient ScheduledExecutorService scheduler;

    private final AtomicLong latestTriggerTimestamp = new AtomicLong(0);

    private final AtomicInteger pendingCounter = new AtomicInteger(0);

    /**
     * Indicates whether a schema change operation (e.g., DDL event) is currently in progress.
     *
     * <p>When set to {@code true}, normal periodic checkpoint triggering is temporarily suspended
     * to ensure a dedicated schema-change checkpoint is completed before applying structural
     * modifications.
     */
    private final AtomicBoolean schemaChanging = new AtomicBoolean(false);

    private final Object lock = new Object();

    /** Flag marking the coordinator as shut down (not accepting any messages anymore). */
    private volatile boolean shutdown;

    /**
     * Marks whether all pipeline subtasks have reached the READY state.
     *
     * <p>This flag is set exactly once during a checkpoint cycle to prevent duplicate invocations
     * of the task-start notification logic and redundant checkpoint scheduling.
     */
    private final AtomicBoolean isAllTaskReady = new AtomicBoolean(false);

    private final ExecutorService executorService;

    private volatile CompletableFuture<CheckpointCoordinatorState> checkpointCoordinatorFuture;
    private volatile FinalCheckpointHandover handover;
    private volatile boolean recovering;
    private volatile boolean recoveredFinal;
    private volatile boolean retryUnsafe;

    private AtomicReference<String> errorByPhysicalVertex = new AtomicReference<>();

    private final IMap<Object, Object> runningJobStateIMap;

    private final CheckpointMonitorService checkpointMonitorService;

    // save pending checkpoint for savepoint, to make sure the different savepoint request can be
    // processed with one savepoint operation in the same time.
    private PendingCheckpoint savepointPendingCheckpoint;

    private final String checkpointStateImapKey;

    private final String readyToCloseImapKey;

    @SneakyThrows
    public CheckpointCoordinator(
            CheckpointManager manager,
            CheckpointStorage checkpointStorage,
            CheckpointConfig checkpointConfig,
            long jobId,
            CheckpointPlan plan,
            CheckpointIDCounter checkpointIdCounter,
            PipelineState pipelineState,
            ExecutorService executorService,
            IMap<Object, Object> runningJobStateIMap,
            boolean isStartWithSavePoint,
            CheckpointMonitorService checkpointMonitorService) {

        this.executorService = executorService;
        this.checkpointManager = manager;
        this.checkpointStorage = checkpointStorage;
        this.jobId = jobId;
        this.pipelineId = plan.getPipelineId();
        this.checkpointStateImapKey = "checkpoint_state_" + jobId + "_" + pipelineId;
        this.readyToCloseImapKey = checkpointStateImapKey + "_ready_to_close";
        this.runningJobStateIMap = runningJobStateIMap;
        this.plan = plan;
        this.coordinatorConfig = checkpointConfig;
        this.checkpointMonitorService = checkpointMonitorService;
        this.pendingCheckpoints = new ConcurrentHashMap<>();
        this.completedCheckpointIds =
                new ArrayDeque<>(coordinatorConfig.getStorage().getMaxRetainedCheckpoints() + 1);
        this.scheduler = createScheduler();
        this.serializer = new ProtoStuffSerializer();
        this.pipelineTasks = getPipelineTasks(plan.getPipelineSubtasks());
        this.actionParallelism = getActionParallelism(plan.getSubtaskActions());
        this.pipelineTaskStatus = new ConcurrentHashMap<>();
        this.checkpointIdCounter = checkpointIdCounter;
        this.readyToCloseStartingTask = new CopyOnWriteArraySet<>();
        this.readyToCloseIdleTask = new CopyOnWriteArraySet<>();
        this.closedIdleTask = new CopyOnWriteArraySet<>();

        LOG.info(
                "Create CheckpointCoordinator, job id: {}, pipeline id: {}, plan: {}",
                jobId,
                pipelineId,
                plan);
        if (pipelineState != null) {
            this.latestCompletedCheckpoint =
                    serializer.deserialize(pipelineState.getStates(), CompletedCheckpoint.class);
            this.latestCompletedCheckpoint.setRestored(true);
            LOG.info(
                    "Restore checkpoint, job id: {}, pipeline id: {}, checkpoint id: {}, data: {} ",
                    jobId,
                    pipelineId,
                    latestCompletedCheckpoint.getCheckpointId(),
                    latestCompletedCheckpoint);
        }
        this.checkpointCoordinatorFuture = new CompletableFuture();

        // For job restore from master node active switch
        CheckpointCoordinatorStatus checkpointCoordinatorStatus =
                (CheckpointCoordinatorStatus) runningJobStateIMap.get(checkpointStateImapKey);

        // This is not a new job
        if (isStartWithSavePoint) {
            updateStatus(CheckpointCoordinatorStatus.RUNNING);
            return;
        }

        // If checkpointCoordinatorStatus is not null it means this CheckpointCoordinator is created
        // by job restore from master node active switch
        if (checkpointCoordinatorStatus != null) {
            if (checkpointCoordinatorStatus.isEndState()) {
                this.checkpointCoordinatorFuture.complete(
                        new CheckpointCoordinatorState(checkpointCoordinatorStatus, null));
            } else {
                updateStatus(CheckpointCoordinatorStatus.RUNNING);
            }
        }
    }

    /**
     * Builds a scheduler with capacity for two workers, started lazily when tasks are scheduled.
     *
     * <p>Only called from the constructor and from a {@code CHECKPOINT_COORDINATOR_RESET} cleanup.
     * Non-reset cleanup leaves the scheduler shut down until {@link #restoreCoordinator(boolean)}
     * revives it for pipeline restore or master failover.
     */
    private ScheduledExecutorService createScheduler() {
        ScheduledThreadPoolExecutor executor =
                new ScheduledThreadPoolExecutor(
                        2,
                        runnable -> {
                            Thread thread = new Thread(runnable);
                            thread.setName(
                                    String.format(
                                            "checkpoint-coordinator-%s/%s", pipelineId, jobId));
                            return thread;
                        });
        executor.setRemoveOnCancelPolicy(true);
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        return MDCTracer.tracing(executor);
    }

    public int getPipelineId() {
        return pipelineId;
    }

    // --------------------------------------------------------------------------------------------
    // The start step of the coordinator
    // --------------------------------------------------------------------------------------------
    /**
     * Entry point for handling task status reports sent by running tasks.
     *
     * <p>This method updates the internal task status map and triggers the appropriate state
     * transition in the checkpoint lifecycle.
     *
     * <p>Status mappings:
     *
     * <ul>
     *   <li>{@code WAITING_RESTORE} → invokes {@link #restoreTaskState(TaskLocation)}
     *   <li>{@code READY_START} → invokes {@link #allTaskReady()}
     * </ul>
     *
     * @param operation the task status report containing task location and status
     */
    protected void reportedTask(TaskReportStatusOperation operation) {
        if (shutdown || recovering) {
            return;
        }
        CompletableFuture<CheckpointCoordinatorState> attempt = checkpointCoordinatorFuture;
        pipelineTaskStatus.put(operation.getLocation().getTaskID(), operation.getStatus());
        CompletableFuture.runAsync(
                        () -> {
                            if (!isCurrent(attempt, null)) {
                                return;
                            }
                            switch (operation.getStatus()) {
                                case WAITING_RESTORE:
                                    restoreTaskState(operation.getLocation());
                                    break;
                                case READY_START:
                                    allTaskReady();
                                    break;
                                default:
                                    break;
                            }
                        },
                        executorService)
                .exceptionally(
                        error -> {
                            failAttempt(
                                    attempt,
                                    "task running failed",
                                    error,
                                    CheckpointCloseReason.CHECKPOINT_INSIDE_ERROR);
                            return null;
                        });
    }

    @VisibleForTesting
    public void handleCoordinatorError(String message, Throwable e, CheckpointCloseReason reason) {
        failAttempt(checkpointCoordinatorFuture, message, e, reason);
    }

    private void failAttempt(
            CompletableFuture<CheckpointCoordinatorState> attempt,
            String message,
            Throwable e,
            CheckpointCloseReason reason) {
        if ((handover != null && !checkpointManager.isCurrentMaster())
                || !claimTermination(attempt)) {
            return;
        }
        LOG.error(message, e);
        CheckpointException checkpointException = new CheckpointException(reason, e);
        errorByPhysicalVertex.compareAndSet(null, ExceptionUtils.getMessage(checkpointException));

        invalidateFinalCheckpoint();
        if (preventsRetry()) {
            errorByPhysicalVertex.updateAndGet(
                    cause ->
                            cause
                                    + " Final checkpoint for "
                                    + getHandoverKey()
                                    + " may have committed. Check sink commits before restarting.");
        }
        // Publishing the failure can synchronously restore this same coordinator. Do not
        // touch the old scheduler, task reports or pending map after releasing the attempt.
        cleanPendingCheckpoint(reason);
        updateStatus(CheckpointCoordinatorStatus.FAILED);
        attempt.complete(
                new CheckpointCoordinatorState(
                        CheckpointCoordinatorStatus.FAILED, errorByPhysicalVertex.get()));
        if (attempt == checkpointCoordinatorFuture) {
            checkpointManager.handleCheckpointError(
                    pipelineId, () -> attempt == checkpointCoordinatorFuture);
        }
    }

    /**
     * Restores the execution state of the specified task from the latest successfully completed
     * checkpoint.
     *
     * <p>This method reconstructs the relevant {@link ActionSubtaskState} instances based on the
     * saved {@link ActionState} information. It supports both coordinator-level and subtask-level
     * state recovery.
     *
     * <p>The restoration respects the current task parallelism and ensures that only relevant
     * subtask states are reassigned to the recovering task.
     *
     * <p>If no checkpoint is available or a corresponding action state cannot be found, the method
     * safely skips restoration for that entry.
     *
     * @param taskLocation identifies the task whose state should be restored
     */
    private void restoreTaskState(TaskLocation taskLocation) {
        List<ActionSubtaskState> states = new ArrayList<>();
        if (latestCompletedCheckpoint != null) {
            if (!latestCompletedCheckpoint.isRestored()) {
                latestCompletedCheckpoint.setRestored(true);
            }
            plan.getSubtaskActions()
                    .get(taskLocation)
                    .forEach(
                            tuple -> {
                                ActionState actionState =
                                        latestCompletedCheckpoint.getTaskStates().get(tuple.f0());
                                if (actionState == null) {
                                    LOG.info(
                                            "Not found task({}) state for key({})",
                                            taskLocation,
                                            tuple.f0());
                                    return;
                                }
                                if (COORDINATOR_INDEX.equals(tuple.f1())) {
                                    states.add(actionState.getCoordinatorState());
                                    return;
                                }
                                // The remap step must be the CURRENT parallelism of this
                                // specific action, not of the task/vertex: a single subtask can
                                // carry several chained actions, and pipelineTasks is keyed by
                                // TaskLocation#getTaskVertexId(), which is unique per subtask (see
                                // actionParallelism's javadoc), so it can never be reused here.
                                final int currentParallelism = actionParallelism.get(tuple.f0());
                                for (int i = tuple.f1();
                                        i < actionState.getParallelism();
                                        i += currentParallelism) {
                                    ActionSubtaskState subtaskState =
                                            actionState.getSubtaskStates().get(i);
                                    if (subtaskState != null) {
                                        states.add(subtaskState);
                                    }
                                }
                            });
        }
        checkpointManager
                .sendOperationToMemberNode(new NotifyTaskRestoreOperation(taskLocation, states))
                .join();
    }

    /**
     * Verifies whether all pipeline tasks are ready to start and triggers the next phase of
     * execution if conditions are satisfied.
     *
     * <p>This method checks that:
     *
     * <ul>
     *   <li>All subtasks have reported their status
     *   <li>All reported statuses are {@code READY_START}
     * </ul>
     *
     * <p>If all tasks are ready, it performs the following actions:
     *
     * <ul>
     *   <li>Ensures the operation executes only once using an atomic guard
     *   <li>Notifies all tasks to start execution
     *   <li>Marks the latest completed checkpoint as completed
     *   <li>Schedules periodic checkpoint triggering if checkpointing is enabled
     * </ul>
     *
     * <p>This method plays a central role in the checkpoint coordinator's state machine by
     * synchronizing the transition from task initialization to active execution.
     */
    private void allTaskReady() {
        if (pipelineTaskStatus.size() != plan.getPipelineSubtasks().size()) {
            return;
        }
        for (SeaTunnelTaskState status : pipelineTaskStatus.values()) {
            if (READY_START != status) {
                return;
            }
        }
        if (!isAllTaskReady.compareAndSet(false, true)) {
            LOG.info("all task already ready, skip notify task start");
            return;
        }
        CompletableFuture<CheckpointCoordinatorState> attempt = checkpointCoordinatorFuture;
        FinalCheckpointHandover.Entry owner = handover == null ? null : handover.current();
        InvocationFuture<?>[] futures = notifyTaskStart();
        CompletableFuture.allOf(futures).join();
        if (!notifyCompleted(attempt, null, latestCompletedCheckpoint)) {
            return;
        }
        if (owner != null) {
            handover.started(owner);
            // A fast bounded source can finish before the last start reply arrives.
            if (readyToCloseStartingTask.containsAll(plan.getStartingSubtasks())) {
                tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);
                return;
            }
        }
        if (coordinatorConfig.isCheckpointEnable()) {
            LOG.info("checkpoint is enabled, start schedule trigger pending checkpoint.");
            scheduleTriggerPendingCheckpoint(coordinatorConfig.getCheckpointInterval());
        } else {
            LOG.info(
                    "checkpoint is disabled, because in batch mode and 'checkpoint.interval' of env is missing.");
        }
    }

    @VisibleForTesting
    protected boolean notifyCompleted(
            CompletableFuture<CheckpointCoordinatorState> attempt,
            PendingCheckpoint pending,
            CompletedCheckpoint completedCheckpoint) {
        if (!isCurrent(attempt, pending)) {
            return false;
        }
        if (completedCheckpoint != null) {
            try {
                LOG.info(
                        "start notify checkpoint completed, job id: {}, pipeline id: {}, checkpoint id: {}.",
                        completedCheckpoint.getJobId(),
                        completedCheckpoint.getPipelineId(),
                        completedCheckpoint.getCheckpointId());
                InvocationFuture<?>[] invocationFutures =
                        notifyCheckpointCompleted(completedCheckpoint);
                // A lost Worker can leave an RPC pending until the transport times out.
                // Cancellation ends the local wait, without implying a successful commit.
                CompletableFuture.anyOf(CompletableFuture.allOf(invocationFutures), attempt).join();
                if (!isCurrent(attempt, pending)) {
                    return false;
                }
                InvocationFuture<?>[] invocationFuturesForEnd =
                        notifyCheckpointEnd(completedCheckpoint);
                CompletableFuture.anyOf(CompletableFuture.allOf(invocationFuturesForEnd), attempt)
                        .join();
                return isCurrent(attempt, pending);
            } catch (Throwable e) {
                if (!isCurrent(attempt, pending)) {
                    return false;
                }
                failAttempt(
                        attempt,
                        "notify checkpoint completed failed",
                        e,
                        CheckpointCloseReason.CHECKPOINT_NOTIFY_COMPLETE_FAILED);
                return false;
            }
        }
        return true;
    }

    /**
     * Sends a start notification to all pipeline subtasks.
     *
     * <p>This method iterates over all subtasks defined in the execution plan and creates a {@code
     * NotifyTaskStartOperation} for each one. The operation is then dispatched to the corresponding
     * member node via the {@code checkpointManager}.
     *
     * <p>The start notification is sent asynchronously, and an array of {@code InvocationFuture}
     * objects is returned. Each future represents the remote invocation result for a specific
     * subtask.
     *
     * <p>The caller may wait for all returned futures to complete (for example, using {@code
     * CompletableFuture.allOf(...)}) in order to ensure that all subtasks have successfully started
     * before proceeding with further actions such as triggering checkpoints.
     *
     * @return an array of {@code InvocationFuture} instances corresponding to the asynchronous
     *     start operations for each pipeline subtask
     */
    public InvocationFuture<?>[] notifyTaskStart() {
        return plan.getPipelineSubtasks().stream()
                .map(NotifyTaskStartOperation::new)
                .map(checkpointManager::sendOperationToMemberNode)
                .toArray(InvocationFuture[]::new);
    }

    public void reportCheckpointErrorFromTask(String errorMsg) {
        handleCoordinatorError(
                "report error from task",
                new SeaTunnelException(errorMsg),
                CheckpointCloseReason.CHECKPOINT_INSIDE_ERROR);
    }

    private void scheduleTriggerPendingCheckpoint(long delayMills) {
        scheduleTriggerPendingCheckpoint(CHECKPOINT_TYPE, delayMills);
    }

    @VisibleForTesting
    protected void scheduleTriggerPendingCheckpoint(
            CheckpointType checkpointType, long delayMills) {
        CompletableFuture<CheckpointCoordinatorState> attempt = checkpointCoordinatorFuture;
        try {
            scheduler.schedule(
                    () -> {
                        if (!isCurrent(attempt, null)) {
                            return;
                        }
                        try {
                            tryTriggerPendingCheckpoint(checkpointType);
                        } catch (Throwable e) {
                            // A thrown trigger would otherwise drop the scheduled checkpoint chain
                            // silently; fail the coordinator so the job can handle the error.
                            failAttempt(
                                    attempt,
                                    String.format(
                                            "Failed to trigger %s for job id: %s, pipeline id: %s",
                                            checkpointType, jobId, pipelineId),
                                    e,
                                    CheckpointCloseReason.CHECKPOINT_INSIDE_ERROR);
                        }
                    },
                    delayMills,
                    TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // Terminal cleanup keeps the scheduler shut down; a concurrent trigger may arrive late.
            LOG.info(
                    "Job {} pipeline {} scheduler is already shut down, skip scheduling a {} checkpoint.",
                    jobId,
                    pipelineId,
                    checkpointType);
        }
    }

    /**
     * Marks a starting task as ready to close and checks whether a final checkpoint should be
     * triggered.
     *
     * <p>This method is invoked when a starting subtask reaches a state where it can be safely
     * closed. The task location is recorded in the {@code readyToCloseStartingTask} set. Once all
     * starting subtasks defined in the execution plan have reported readiness, a final checkpoint
     * of type {@code COMPLETED_POINT_TYPE} is triggered.
     *
     * <p>The final checkpoint ensures that all state is fully persisted before the job transitions
     * to a terminal state, providing consistency and fault tolerance guarantees.
     *
     * @param taskLocation the location metadata of the task that is ready to close
     */
    protected void readyToClose(TaskLocation taskLocation) {
        if (shutdown && !recovering) {
            return;
        }
        readyToCloseStartingTask.add(taskLocation);
        updateReadyToCloseStartingTask();
        if (readyToCloseStartingTask.containsAll(plan.getStartingSubtasks())
                && (handover == null || !handover.current().executions().isEmpty())) {
            tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);
        }
    }

    private Set<TaskLocation> loadReadyToCloseStartingTask() {
        try {
            Object stored = runningJobStateIMap.get(readyToCloseImapKey);
            if (stored instanceof Set) {
                Set<TaskLocation> result = (Set<TaskLocation>) stored;
                LOG.info(
                        "Loaded readyToCloseStartingTask from IMap, job id: {}, pipeline id: {}, value: {}",
                        jobId,
                        pipelineId,
                        result);
                return result;
            }
            return null;
        } catch (Exception e) {
            LOG.error(
                    "Failed to load readyToCloseStartingTask from IMap, job id: {}, pipeline id: {}.",
                    jobId,
                    pipelineId,
                    e);
            throw new RuntimeException(
                    "Failed to load readyToCloseStartingTask from IMap, key: "
                            + readyToCloseImapKey,
                    e);
        }
    }

    private void updateReadyToCloseStartingTask() {
        try {
            RetryUtils.retryWithException(
                    () -> {
                        runningJobStateIMap.compute(
                                readyToCloseImapKey,
                                (k, exist) -> {
                                    Set<TaskLocation> merged =
                                            exist instanceof Set
                                                    ? new HashSet<>((Set<TaskLocation>) exist)
                                                    : new HashSet<>();
                                    merged.addAll(readyToCloseStartingTask);
                                    return merged;
                                });
                        return null;
                    },
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            ExceptionUtil::isOperationNeedRetryException,
                            Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            LOG.error(
                    "Failed to persist readyToCloseStartingTask to IMap after retries, key: {}."
                            + " Failing the job to avoid an unrecoverable stuck state on master failover.",
                    readyToCloseImapKey,
                    e);
            throw new RuntimeException(
                    "Failed to persist readyToCloseStartingTask to IMap, key: "
                            + readyToCloseImapKey,
                    e);
        }
    }

    protected void readyToCloseIdleTask(TaskLocation taskLocation) {
        if (shutdown || recovering) {
            return;
        }
        if (plan.getStartingSubtasks().contains(taskLocation)) {
            throw new UnsupportedOperationException("Unsupported close starting task");
        }

        LOG.info(
                "Received close idle task, task id: {}, pipeline id: {}, job id: {}, detail: {}",
                taskLocation.getTaskID(),
                taskLocation.getPipelineId(),
                taskLocation.getJobId(),
                taskLocation);
        synchronized (readyToCloseIdleTask) {
            if (readyToCloseIdleTask.contains(taskLocation)
                    || closedIdleTask.contains(taskLocation)) {
                LOG.warn(
                        "task already in closed, task id: {}, pipeline id: {}, job id: {}, detail: {}",
                        taskLocation.getTaskID(),
                        taskLocation.getPipelineId(),
                        taskLocation.getJobId(),
                        taskLocation);
                return;
            }

            List<TaskLocation> subTaskList = new ArrayList<>();
            for (TaskLocation subTask : plan.getPipelineSubtasks()) {
                if (subTask.getTaskGroupLocation().equals(taskLocation.getTaskGroupLocation())) {
                    // close all subtask in the same task group
                    subTaskList.add(subTask);
                    LOG.info(
                            "Add task to prepare close list, task id: {}, pipeline id: {}, job id: {}",
                            subTask.getTaskID(),
                            subTask.getPipelineId(),
                            subTask.getJobId());
                }
            }
            readyToCloseIdleTask.addAll(subTaskList);
        }
    }

    protected void completedCloseIdleTask(TaskLocation taskLocation) {
        synchronized (readyToCloseIdleTask) {
            if (readyToCloseIdleTask.contains(taskLocation)) {
                readyToCloseIdleTask.remove(taskLocation);
                closedIdleTask.add(taskLocation);
                LOG.info(
                        "Completed close task, task id: {}, pipeline id: {}, job id: {}",
                        taskLocation.getTaskID(),
                        taskLocation.getPipelineId(),
                        taskLocation.getJobId());
            }
        }
    }

    public String getHandoverKey() {
        return FinalCheckpointHandover.key(jobId, pipelineId);
    }

    /** Attach before the job can receive operations. A pre-upgrade job retains its legacy path. */
    public void initializeHandover(SubPlan pipeline, boolean restart) {
        recovering = restart && pipeline.getPipelineState() != PipelineStatus.CREATED;
        if (!recovering) {
            handover =
                    FinalCheckpointHandover.open(
                            getHandoverKey(), runningJobStateIMap, pipeline, restart);
            if (restart && handover != null) {
                handover.takeover();
            }
        }
    }

    public boolean preventsRetry() {
        return retryUnsafe || (handover != null && handover.preventsRetry());
    }

    /** Pipeline retries create new executions. A leader switch alone does not. */
    public void prepareRetry() {
        if (handover != null) {
            handover.invalidate();
            handover.reset();
        }
        readyToCloseStartingTask.clear();
        runningJobStateIMap.remove(readyToCloseImapKey);
        recoveredFinal = false;
    }

    /** Resolve the previous owner's right to notify sinks before starting any vertex callbacks. */
    public boolean recoverFinalCheckpoint(SubPlan pipeline, boolean healthy) {
        if (!recovering) {
            return false;
        }
        PipelineStatus status = pipeline.getPipelineState();
        FinalCheckpointHandover.Phase phase;
        boolean canceled = false;
        String failure = null;
        try {
            requireCurrentMaster();
            handover =
                    FinalCheckpointHandover.open(
                            getHandoverKey(), runningJobStateIMap, pipeline, true);
            phase = handover == null ? FinalCheckpointHandover.Phase.OPEN : handover.takeover();
            // Checkpoint failure also puts a pipeline in CANCELING. Only a job-level cancel
            // expresses user intent and takes priority over uncertain sink outcomes.
            Object jobStatus = runningJobStateIMap.get(jobId);
            canceled = jobStatus == JobStatus.CANCELING || jobStatus == JobStatus.CANCELED;
            // A one-shot restore or start report may have reached only the former master.
            // Never replay location-only reports into a different execution. Retry the pipeline
            // if there is no proof of startup for every group in a new-format running job.
            if (phase == FinalCheckpointHandover.Phase.OPEN
                    && status == PipelineStatus.RUNNING
                    && handover != null
                    && !handover.startupConfirmed()) {
                handover.invalidate();
                phase = FinalCheckpointHandover.Phase.INVALID;
            }
        } catch (RuntimeException error) {
            requireCurrentMaster();
            retryUnsafe = true;
            phase = FinalCheckpointHandover.Phase.UNCERTAIN;
            failure = error.toString();
            LOG.error("Cannot recover {}", getHandoverKey(), error);
        }
        requireCurrentMaster();
        if (phase == FinalCheckpointHandover.Phase.OPEN
                && !canceled
                && (status != PipelineStatus.RUNNING || !pipeline.allVerticesFinished())) {
            // Keep accepting close reports during RESET. Only a new attempt discards them.
            recovering = status == PipelineStatus.RUNNING;
            return false;
        }
        boolean success =
                !canceled
                        && phase == FinalCheckpointHandover.Phase.CONFIRMED
                        && status == PipelineStatus.RUNNING
                        && healthy;
        String reason =
                "Cannot resume final checkpoint for "
                        + getHandoverKey()
                        + " ("
                        + phase
                        + ")"
                        + (failure != null ? ": " + failure : "")
                        + (preventsRetry() ? ". Check sink commits before restarting." : "");
        recoveredFinal = success;
        recovering = false;
        cleanPendingCheckpoint(
                success
                        ? CheckpointCloseReason.CHECKPOINT_COORDINATOR_COMPLETED
                        : CheckpointCloseReason.PIPELINE_END);
        checkpointCoordinatorFuture.complete(
                new CheckpointCoordinatorState(
                        success
                                ? CheckpointCoordinatorStatus.FINISHED
                                : canceled
                                        ? CheckpointCoordinatorStatus.CANCELED
                                        : CheckpointCoordinatorStatus.FAILED,
                        success || canceled ? null : reason));
        if (!success && !canceled && !status.isEndState()) {
            pipeline.makePipelineFailing(new IllegalStateException(reason));
        }
        return true;
    }

    private void requireCurrentMaster() {
        if (!checkpointManager.isCurrentMaster()) {
            throw new java.util.concurrent.CancellationException(
                    "Leadership lost for " + getHandoverKey());
        }
    }

    private void invalidateFinalCheckpoint() {
        if (handover != null) {
            try {
                handover.invalidate();
            } catch (RuntimeException failure) {
                retryUnsafe = true;
                LOG.error(
                        "Unable to invalidate {}. Check sink commits before restarting.",
                        getHandoverKey(),
                        failure);
            }
        }
    }

    protected void restoreCoordinator(boolean alreadyStarted) {
        LOG.info("received restore CheckpointCoordinator with alreadyStarted: {}", alreadyStarted);
        errorByPhysicalVertex = new AtomicReference<>();
        synchronized (lock) {
            checkpointCoordinatorFuture = new CompletableFuture<>();
        }
        updateStatus(CheckpointCoordinatorStatus.RUNNING);

        Set<TaskLocation> restoredReadyToClose = loadReadyToCloseStartingTask();

        cleanPendingCheckpoint(CheckpointCloseReason.CHECKPOINT_COORDINATOR_RESET);
        shutdown = false;

        if (restoredReadyToClose != null && !restoredReadyToClose.isEmpty()) {
            readyToCloseStartingTask.addAll(restoredReadyToClose);
            LOG.info(
                    "Restored readyToCloseStartingTask, restored count: {}, "
                            + "total starting subtasks: {}, job id: {}, pipeline id: {}",
                    readyToCloseStartingTask.size(),
                    plan.getStartingSubtasks().size(),
                    jobId,
                    pipelineId);
        }

        if (alreadyStarted) {
            // SubPlan accepts FINISHED physical groups only for unbounded readers while every
            // coordinator is RUNNING. Rebuild their idle-close bookkeeping before triggering a
            // checkpoint: those groups no longer run and cannot acknowledge another barrier.
            // This is a second read of the execution state after SubPlan's decision. A group that
            // turns FINISHED between the two reads is treated as closed as well; a running
            // pipeline only finishes an unbounded reader group through the idle-close handshake.
            Set<TaskGroupLocation> finishedGroups =
                    plan.getPipelineSubtasks().stream()
                            .map(TaskLocation::getTaskGroupLocation)
                            .distinct()
                            .filter(
                                    group ->
                                            ExecutionState.FINISHED.equals(
                                                    runningJobStateIMap.get(group)))
                            .collect(Collectors.toSet());
            plan.getPipelineSubtasks().stream()
                    .filter(task -> finishedGroups.contains(task.getTaskGroupLocation()))
                    .forEach(closedIdleTask::add);
            isAllTaskReady.set(true);
            // Finished groups still receive CheckpointFinishedOperation here: the hosting worker
            // resolves them through its finishedExecutionContexts fallback. If that worker is
            // gone, the send fails and the error path restarts the pipeline as before.
            if (!notifyCompleted(checkpointCoordinatorFuture, null, latestCompletedCheckpoint)) {
                return;
            }
            recovering = false;
            if (readyToCloseStartingTask.size() == plan.getStartingSubtasks().size()) {
                // All sources already finished before failover; complete the job now.
                tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);
            } else {
                tryTriggerPendingCheckpoint(CHECKPOINT_TYPE);
            }
        } else {
            recovering = false;
            isAllTaskReady.set(false);
        }
    }
    /**
     * Attempts to trigger a pending checkpoint based on the given checkpoint type.
     *
     * <p>This method enforces several preconditions before initiating a checkpoint:
     *
     * <ul>
     *   <li>The current thread must not be interrupted
     *   <li>All pipeline tasks must be in READY state
     *   <li>The configured checkpoint interval must have elapsed (except for final or schema change
     *       checkpoints)
     * </ul>
     *
     * <p>If the minimum interval has not yet passed, the checkpoint trigger will be rescheduled for
     * the remaining delay time.
     *
     * <p>This mechanism ensures stable and controlled checkpoint scheduling, preventing excessive
     * checkpoint triggering while maintaining data consistency.
     *
     * @param checkpointType the type of checkpoint to trigger, which determines whether interval
     *     constraints should be applied
     */
    protected void tryTriggerPendingCheckpoint(CheckpointType checkpointType) {
        if (shutdown || recovering) {
            return;
        }
        if (Thread.currentThread().isInterrupted()) {
            LOG.warn("currentThread already be interrupted, skip trigger checkpoint");
            return;
        }
        final long currentTimestamp = Instant.now().toEpochMilli();
        if (checkpointType.notFinalCheckpoint() && checkpointType.notSchemaChangeCheckpoint()) {
            if (!isAllTaskReady.get()) {
                LOG.info("Not all tasks are ready, skipping checkpoint trigger");
                return;
            }
            long interval = currentTimestamp - latestTriggerTimestamp.get();
            if (interval <= 0) {
                LOG.error(
                        "The time on your server may not be incremental which can lead checkpoint to stop. "
                                + "The latestTriggerTimestamp: ({}), but the currentTimestamp: ({})",
                        latestTriggerTimestamp.get(),
                        currentTimestamp);
            }
            if (interval < coordinatorConfig.getCheckpointInterval()) {
                LOG.info(
                        "skip trigger checkpoint "
                                + "because the last trigger timestamp is ({}) and current timestamp is ({}), "
                                + "the interval is less than config.",
                        latestTriggerTimestamp.get(),
                        currentTimestamp);
                scheduleTriggerPendingCheckpoint(
                        checkpointType, coordinatorConfig.getCheckpointInterval() - interval);
                return;
            }

            if (latestCompletedCheckpoint != null
                    && coordinatorConfig.getCheckpointMinPause() != -1) {
                long lastCompletedTime = latestCompletedCheckpoint.getCompletedTimestamp();
                long timeSinceLastCompleted = currentTimestamp - lastCompletedTime;
                if (timeSinceLastCompleted < coordinatorConfig.getCheckpointMinPause()) {
                    long minPauseDelay =
                            coordinatorConfig.getCheckpointMinPause() - timeSinceLastCompleted;
                    LOG.info(
                            "skip trigger checkpoint "
                                    + "because the last completed timestamp is {} and current timestamp is {}, "
                                    + "the time since completion ({} ms) is less than min-pause ({} ms).",
                            lastCompletedTime,
                            currentTimestamp,
                            timeSinceLastCompleted,
                            coordinatorConfig.getCheckpointMinPause());
                    scheduleTriggerPendingCheckpoint(checkpointType, minPauseDelay);
                    return;
                }
            }
        }
        synchronized (lock) {
            if (isCompleted() || isShutdown()) {
                LOG.warn(
                        "can't trigger checkpoint with type: {}, because checkpoint coordinator"
                                + " already have last completed checkpoint: ({}) or shutdown ({}).",
                        checkpointType,
                        latestCompletedCheckpoint != null
                                ? latestCompletedCheckpoint.getCheckpointType()
                                : "null",
                        shutdown);
                return;
            }

            if (schemaChanging.get() && checkpointType.isGeneralCheckpoint()) {
                LOG.info("skip trigger generic-checkpoint because schema change in progress");
                return;
            }

            if (pendingCounter.get() > 0) {
                scheduleTriggerPendingCheckpoint(checkpointType, 500L);
                LOG.debug("skip trigger checkpoint because there is already a pending checkpoint.");
                return;
            }

            CompletableFuture<PendingCheckpoint> pendingCheckpoint =
                    createPendingCheckpoint(currentTimestamp, checkpointType);
            startTriggerPendingCheckpoint(pendingCheckpoint);
            // if checkpoint type are final type, we don't need to trigger next checkpoint
            if (checkpointType.notFinalCheckpoint() && checkpointType.notSchemaChangeCheckpoint()) {
                scheduleTriggerPendingCheckpoint(coordinatorConfig.getCheckpointInterval());
            } else {
                LOG.info(
                        "skip schedule trigger checkpoint because checkpoint type is {}",
                        checkpointType);
            }
        }
    }

    private boolean isShutdown() {
        return shutdown;
    }

    public static Map<Long, Integer> getPipelineTasks(Set<TaskLocation> pipelineSubtasks) {
        return pipelineSubtasks.stream()
                .collect(Collectors.groupingBy(TaskLocation::getTaskVertexId, Collectors.toList()))
                .entrySet()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().size()));
    }

    /**
     * Derives the current parallelism of every action from the subtask-to-action mapping of the
     * checkpoint plan.
     *
     * <p>{@code
     * org.apache.seatunnel.engine.server.dag.physical.PhysicalPlanGenerator#fillCheckpointPlan}
     * (and the enumerator/committer task wiring around it) records, for every subtask, one {@code
     * (ActionStateKey, index)} tuple per action that subtask participates in, where {@code index}
     * is that subtask's own parallelism index (or {@link CheckpointPlan#COORDINATOR_INDEX} for
     * coordinator-only tasks such as the split enumerator). Counting, per action, how many tuples
     * carry a real (non-coordinator) index therefore yields exactly the number of subtasks
     * currently running that action, i.e. its current parallelism.
     *
     * <p>This must NOT be approximated via {@link #getPipelineTasks(Set)}: that map is keyed by
     * {@link TaskLocation#getTaskVertexId()}, which folds in the subtask's own parallelism index
     * and is therefore unique per subtask (see the {@link TaskLocation} constructor), so grouping
     * by it always yields a group size of 1 regardless of the action's real parallelism.
     *
     * @param subtaskActions the subtask-to-action mapping of the checkpoint plan
     * @return the current parallelism of every action key found in {@code subtaskActions}
     */
    public static Map<ActionStateKey, Integer> getActionParallelism(
            Map<TaskLocation, Set<Tuple2<ActionStateKey, Integer>>> subtaskActions) {
        return subtaskActions.values().stream()
                .flatMap(Set::stream)
                .filter(tuple -> !COORDINATOR_INDEX.equals(tuple.f1()))
                .collect(Collectors.groupingBy(Tuple2::f0, Collectors.summingInt(tuple -> 1)));
    }

    public PassiveCompletableFuture<CompletedCheckpoint> startSavepoint() {
        return startSavepoint(checkpointCoordinatorFuture);
    }

    @SneakyThrows
    private PassiveCompletableFuture<CompletedCheckpoint> startSavepoint(
            CompletableFuture<CheckpointCoordinatorState> attempt) {
        LOG.info("start save point for job id: {}.", jobId);
        CompletableFuture<PendingCheckpoint> savepoint;
        synchronized (lock) {
            while (pendingCounter.get() > 0 && isCurrent(attempt, null) && !recovering) {
                if (savepointPendingCheckpoint != null
                        && !savepointPendingCheckpoint.getCompletableFuture().isDone()) {
                    return savepointPendingCheckpoint.getCompletableFuture();
                }
                lock.wait(500);
            }
            if (recovering || !isCurrent(attempt, null) || isCompleted()) {
                return completableFutureWithError(
                        CheckpointCloseReason.CHECKPOINT_COORDINATOR_SHUTDOWN);
            }
            if (!isAllTaskReady.get()) {
                return completableFutureWithError(
                        CheckpointCloseReason.TASK_NOT_ALL_READY_WHEN_SAVEPOINT);
            }
            savepoint = createPendingCheckpoint(Instant.now().toEpochMilli(), SAVEPOINT_TYPE);
            startTriggerPendingCheckpoint(savepoint);
        }
        PendingCheckpoint created = savepoint.join();
        synchronized (lock) {
            if (isCurrent(attempt, created)) {
                savepointPendingCheckpoint = created;
                lock.notifyAll();
            }
        }
        return created.getCompletableFuture();
    }

    public PassiveCompletableFuture<CheckpointCoordinatorState> startSavepointAndWaitComplete() {
        CompletableFuture<CheckpointCoordinatorState> result = new CompletableFuture<>();
        CompletableFuture<CheckpointCoordinatorState> attempt = checkpointCoordinatorFuture;
        PassiveCompletableFuture<CompletedCheckpoint> savepointFuture;
        try {
            savepointFuture = startSavepoint(attempt);
        } catch (Throwable e) {
            result.completeExceptionally(e);
            return new PassiveCompletableFuture<>(result);
        }

        savepointFuture.whenCompleteAsync(
                (completedCheckpoint, error) -> {
                    if (error != null) {
                        result.completeExceptionally(error);
                        return;
                    }
                    if (completedCheckpoint == null) {
                        result.completeExceptionally(
                                new CheckpointException(CheckpointCloseReason.PIPELINE_END));
                        return;
                    }
                    attempt.whenComplete(
                            (state, stateError) -> {
                                if (stateError != null) {
                                    result.completeExceptionally(stateError);
                                } else {
                                    result.complete(state);
                                }
                            });
                },
                executorService);
        return new PassiveCompletableFuture<>(result);
    }

    private PassiveCompletableFuture<CompletedCheckpoint> completableFutureWithError(
            CheckpointCloseReason closeReason) {
        CompletableFuture<CompletedCheckpoint> future = new CompletableFuture<>();
        future.completeExceptionally(new CheckpointException(closeReason));
        return new PassiveCompletableFuture<>(future);
    }

    private void startTriggerPendingCheckpoint(CompletableFuture<PendingCheckpoint> creation) {
        CompletableFuture<CheckpointCoordinatorState> attempt = checkpointCoordinatorFuture;
        pendingCounter.incrementAndGet();
        creation.whenCompleteAsync(
                (pending, failure) -> {
                    if (failure != null) {
                        failAttempt(
                                attempt,
                                "Cannot register checkpoint",
                                failure,
                                CheckpointCloseReason.CHECKPOINT_INSIDE_ERROR);
                    } else if (isCurrent(attempt, pending)) {
                        triggerRegisteredCheckpoint(attempt, pending);
                    }
                },
                executorService);
    }

    /** Register completion before sending the barrier. A local task can acknowledge immediately. */
    private void triggerRegisteredCheckpoint(
            CompletableFuture<CheckpointCoordinatorState> attempt, PendingCheckpoint pending) {
        FinalCheckpointHandover.Entry waiting =
                handover != null
                                && pending.getCheckpointType()
                                        == CheckpointType.COMPLETED_POINT_TYPE
                        ? handover.current()
                        : null;
        pending.getCompletableFuture()
                .whenCompleteAsync(
                        (completed, failure) -> {
                            if (!isCurrent(attempt, pending)) {
                                return;
                            }
                            if (failure != null) {
                                failAttempt(
                                        attempt,
                                        "Checkpoint failed",
                                        failure,
                                        CheckpointCloseReason.CHECKPOINT_INSIDE_ERROR);
                                return;
                            }
                            if (completed == null) {
                                return;
                            }
                            try {
                                if (waiting != null) {
                                    completeFinalCheckpoint(attempt, waiting, pending, completed);
                                } else {
                                    completePendingCheckpoint(attempt, pending, completed);
                                }
                            } catch (Throwable error) {
                                failAttempt(
                                        attempt,
                                        "Cannot complete checkpoint",
                                        error,
                                        CheckpointCloseReason.CHECKPOINT_INSIDE_ERROR);
                            }
                        },
                        executorService);

        // Already on the coordinator executor. Do not enqueue a barrier and block this pool.
        try {
            CheckpointBarrier barrier =
                    new CheckpointBarrier(
                            pending.getCheckpointId(),
                            pending.getCheckpointTimestamp(),
                            pending.getCheckpointType(),
                            new HashSet<>(readyToCloseIdleTask),
                            new HashSet<>(closedIdleTask));
            if (!isCurrent(attempt, pending)) {
                return;
            }
            InvocationFuture<?>[] triggered = triggerCheckpoint(barrier);
            if (waiting != null) {
                CompletableFuture.allOf(triggered)
                        .whenCompleteAsync(
                                (ignored, error) -> {
                                    if (error != null && isCurrent(attempt, pending)) {
                                        failAttempt(
                                                attempt,
                                                "Final barrier rejected",
                                                error,
                                                CheckpointCloseReason.CHECKPOINT_INSIDE_ERROR);
                                    }
                                },
                                executorService);
            }
            if (coordinatorConfig.isCheckpointEnable() || waiting != null) {
                armTimeout(attempt, pending);
            }
        } catch (Exception failure) {
            if (isCurrent(attempt, pending)) {
                failAttempt(
                        attempt,
                        "Cannot trigger checkpoint barrier",
                        failure,
                        CheckpointCloseReason.CHECKPOINT_INSIDE_ERROR);
            }
        }
    }

    private void armTimeout(
            CompletableFuture<CheckpointCoordinatorState> attempt, PendingCheckpoint pending) {
        long timeout =
                pending.getCheckpointType().isSchemaChangeAfterCheckpoint()
                        ? coordinatorConfig.getSchemaChangeCheckpointTimeout()
                        : coordinatorConfig.getCheckpointTimeout();
        synchronized (lock) {
            if (!isCurrent(attempt, pending)) {
                return;
            }
            pending.setCheckpointTimeOutFuture(
                    scheduler.schedule(
                            () -> {
                                if (isCurrent(attempt, pending) && !pending.isFullyAcknowledged()) {
                                    failAttempt(
                                            attempt,
                                            "Checkpoint timed out: " + pending.getInfo(),
                                            null,
                                            CheckpointCloseReason.CHECKPOINT_EXPIRED);
                                }
                            },
                            timeout,
                            TimeUnit.MILLISECONDS));
        }
    }

    private boolean isCurrent(
            CompletableFuture<CheckpointCoordinatorState> attempt, PendingCheckpoint pending) {
        return !shutdown
                && !attempt.isDone()
                && attempt == checkpointCoordinatorFuture
                && (pending == null
                        || pendingCheckpoints.get(pending.getCheckpointId()) == pending);
    }

    /** Publish a final outcome only after every sink completion call returned successfully. */
    private void completeFinalCheckpoint(
            CompletableFuture<CheckpointCoordinatorState> attempt,
            FinalCheckpointHandover.Entry waiting,
            PendingCheckpoint pending,
            CompletedCheckpoint completed) {
        if (waiting.timestamp != pending.getCheckpointTimestamp()) {
            return;
        }
        FinalCheckpointHandover.Entry notification = handover.notifying(waiting);
        if (notification == null
                || !isCurrent(attempt, pending)
                || !notifyCompleted(attempt, pending, completed)
                || !handover.confirm(notification)) {
            return;
        }
        synchronized (lock) {
            if (!isCurrent(attempt, pending)) {
                return;
            }
            latestCompletedCheckpoint = completed;
            pendingCheckpoints.remove(pending.getCheckpointId(), pending);
        }
        pending.abortCheckpointTimeoutFutureWhenIsCompleted();
        if (checkpointMonitorService != null) {
            checkpointMonitorService.onCheckpointCompleted(
                    completed, CheckpointMonitorService.calculateStateSize(completed));
        }
        finishAttempt(attempt, CheckpointCoordinatorStatus.FINISHED);
    }

    private CompletableFuture<PendingCheckpoint> createPendingCheckpoint(
            long triggerTimestamp, CheckpointType checkpointType) {
        synchronized (lock) {
            CompletableFuture<Long> idFuture;
            if (checkpointType.notCompletedCheckpoint()) {
                idFuture =
                        CompletableFuture.supplyAsync(
                                () -> {
                                    try {
                                        // this must happen outside the coordinator-wide lock,
                                        // because it communicates with external services
                                        // (in HA mode) and may block for a while.
                                        return checkpointIdCounter.getAndIncrement();
                                    } catch (Throwable e) {
                                        // The registration callback checks the original attempt.
                                        throw new CompletionException(e);
                                    }
                                },
                                executorService);
            } else {
                idFuture =
                        CompletableFuture.supplyAsync(
                                () -> Barrier.PREPARE_CLOSE_BARRIER_ID, executorService);
            }
            return triggerPendingCheckpoint(triggerTimestamp, idFuture, checkpointType);
        }
    }

    private CompletableFuture<PendingCheckpoint> triggerPendingCheckpoint(
            long triggerTimestamp,
            CompletableFuture<Long> idFuture,
            CheckpointType checkpointType) {
        if (!Thread.holdsLock(lock)) {
            throw new RuntimeException(
                    String.format(
                            "Unsafe invoke, the current thread[%s] has not acquired the lock[%s].",
                            Thread.currentThread().getName(), this.lock.toString()));
        }

        latestTriggerTimestamp.set(triggerTimestamp);
        CompletableFuture<CheckpointCoordinatorState> attempt = checkpointCoordinatorFuture;
        FinalCheckpointHandover.Entry owner =
                handover != null && checkpointType == CheckpointType.COMPLETED_POINT_TYPE
                        ? handover.current()
                        : null;
        return idFuture.thenApplyAsync(
                        checkpointId -> {
                            long timestamp = triggerTimestamp;
                            if (owner != null) {
                                FinalCheckpointHandover.Entry waiting =
                                        handover.begin(owner, triggerTimestamp);
                                if (waiting == null) {
                                    throw new IllegalStateException(
                                            "Lost ownership of " + getHandoverKey());
                                }
                                timestamp = waiting.timestamp;
                            }
                            return new PendingCheckpoint(
                                    this.jobId,
                                    this.plan.getPipelineId(),
                                    checkpointId,
                                    timestamp,
                                    checkpointType,
                                    getNotYetAcknowledgedTasks(),
                                    getTaskStatistics(),
                                    getActionStates());
                        },
                        executorService)
                .thenApplyAsync(
                        pendingCheckpoint -> {
                            synchronized (lock) {
                                if (shutdown
                                        || attempt.isDone()
                                        || attempt != checkpointCoordinatorFuture) {
                                    throw new IllegalStateException(
                                            "Checkpoint attempt expired: " + getHandoverKey());
                                }
                                pendingCheckpoints.put(
                                        pendingCheckpoint.getCheckpointId(), pendingCheckpoint);
                            }
                            if (checkpointMonitorService != null) {
                                checkpointMonitorService.onCheckpointTriggered(
                                        jobId,
                                        plan.getPipelineId(),
                                        pendingCheckpoint.getCheckpointId(),
                                        pendingCheckpoint.getCheckpointType(),
                                        pendingCheckpoint.getCheckpointTimestamp(),
                                        pendingCheckpoint.getTotalSubtasks());
                            }
                            return pendingCheckpoint;
                        },
                        executorService);
    }

    private Set<Long> getNotYetAcknowledgedTasks() {
        return plan.getPipelineSubtasks().stream()
                .filter(e -> !closedIdleTask.contains(e))
                .map(TaskLocation::getTaskID)
                .collect(Collectors.toCollection(CopyOnWriteArraySet::new));
    }

    private Map<ActionStateKey, ActionState> getActionStates() {
        Map<ActionStateKey, Integer> pipelineActions = new HashMap<>(plan.getPipelineActions());
        Set<ActionStateKey> closedActionKeys =
                plan.getSubtaskActions().entrySet().stream()
                        .filter(
                                entry ->
                                        SeaTunnelTaskState.CLOSED.equals(
                                                this.pipelineTaskStatus.get(
                                                        entry.getKey().getTaskID())))
                        .flatMap(entry -> entry.getValue().stream().map(Tuple2::f0))
                        .collect(Collectors.toSet());
        pipelineActions.keySet().removeAll(closedActionKeys);

        return pipelineActions.entrySet().stream()
                .collect(
                        Collectors.toMap(
                                Map.Entry::getKey,
                                entry -> new ActionState(entry.getKey(), entry.getValue())));
    }

    private Map<Long, TaskStatistics> getTaskStatistics() {
        Map<Long, Integer> tasks = new HashMap<>(this.pipelineTasks);
        for (Long taskId : this.pipelineTasks.keySet()) {
            if (SeaTunnelTaskState.CLOSED.equals(this.pipelineTaskStatus.get(taskId))) {
                tasks.remove(taskId);
            }
        }
        return tasks.entrySet().stream()
                .collect(
                        Collectors.toMap(
                                Map.Entry::getKey,
                                entry -> new TaskStatistics(entry.getKey(), entry.getValue())));
    }

    public InvocationFuture<?>[] triggerCheckpoint(CheckpointBarrier checkpointBarrier) {
        return plan.getStartingSubtasks().stream()
                .filter(
                        taskLocation ->
                                !SeaTunnelTaskState.CLOSED.equals(
                                        this.pipelineTaskStatus.get(taskLocation.getTaskID())))
                .map(
                        taskLocation ->
                                new CheckpointBarrierTriggerOperation(
                                        checkpointBarrier, taskLocation))
                .map(checkpointManager::sendOperationToMemberNode)
                .toArray(InvocationFuture[]::new);
    }

    /**
     * Cleans and aborts all pending checkpoints due to the given close reason.
     *
     * <p>This method forcefully terminates all in-progress {@code PendingCheckpoint}s and resets
     * the internal coordinator state. It is typically invoked when the checkpoint coordinator is
     * shutting down, resetting, or when the job reaches a terminal state.
     *
     * <p>The cleanup process includes:
     *
     * <ul>
     *   <li>Marking the coordinator as shutdown
     *   <li>Resetting task readiness state
     *   <li>Aborting all pending checkpoints with the provided {@code CheckpointCloseReason}
     *   <li>Notifying the {@code CheckpointMonitorService} about checkpoint failures (except when
     *       caused by a coordinator reset)
     *   <li>Clearing all internal tracking structures
     *   <li>Resetting counters and schema change flags
     *   <li>Stopping the scheduler thread pool; recreating it only for {@code
     *       CHECKPOINT_COORDINATOR_RESET}
     * </ul>
     *
     * <p>If the close reason is {@code CHECKPOINT_COORDINATOR_RESET}, the monitor service will
     * clear all in-progress checkpoint metadata without reporting them as failures.
     *
     * <p>This method clears residual checkpoint state. Only reset cleanup prepares the scheduler
     * for a restart; other close reasons leave it shut down until {@code restoreCoordinator} runs.
     *
     * @param closedReason the reason why pending checkpoints are being closed; determines how
     *     monitoring and cleanup are handled
     */
    protected void cleanPendingCheckpoint(CheckpointCloseReason closedReason) {
        shutdown = true;
        isAllTaskReady.set(false);
        synchronized (lock) {
            LOG.info("start clean pending checkpoint cause {}", closedReason.message());
            if (!pendingCheckpoints.isEmpty()) {
                pendingCheckpoints
                        .values()
                        .forEach(
                                pendingCheckpoint -> {
                                    if (checkpointMonitorService != null
                                            && closedReason
                                                    != CheckpointCloseReason
                                                            .CHECKPOINT_COORDINATOR_RESET) {
                                        checkpointMonitorService.onCheckpointFailed(
                                                jobId,
                                                plan.getPipelineId(),
                                                pendingCheckpoint.getCheckpointId(),
                                                pendingCheckpoint.getCheckpointType(),
                                                closedReason,
                                                null,
                                                pendingCheckpoint.getCheckpointTimestamp());
                                    }
                                    pendingCheckpoint.abortCheckpoint(closedReason, null);
                                });
                pendingCheckpoints.clear();
            }
            pipelineTaskStatus.clear();
            if (closedReason != CheckpointCloseReason.CHECKPOINT_COORDINATOR_RESET) {
                readyToCloseStartingTask.clear();
            }
            readyToCloseIdleTask.clear();
            closedIdleTask.clear();
            pendingCounter.set(0);
            savepointPendingCheckpoint = null;
            lock.notifyAll();
            schemaChanging.set(false);
            // A timeout can be the caller. Cancel queued timers without interrupting the
            // thread that still needs to publish the result and notify the pipeline.
            scheduler.shutdown();
            // Non-reset cleanup leaves the scheduler shut down, so late callbacks cannot start
            // workers on a replacement after the pipeline ends. restoreCoordinator() revives it
            // through RESET for either pipeline restore or master failover.
            if (closedReason == CheckpointCloseReason.CHECKPOINT_COORDINATOR_RESET) {
                scheduler = createScheduler();
            }
        }
        if (closedReason != CheckpointCloseReason.CHECKPOINT_COORDINATOR_RESET) {
            try {
                runningJobStateIMap.remove(readyToCloseImapKey);
            } catch (RuntimeException e) {
                // Job cleanup removes this key again. Do not strand a completed coordinator.
                LOG.warn("Failed to clear {}", readyToCloseImapKey, e);
            }
        }
        if (checkpointMonitorService != null
                && closedReason == CheckpointCloseReason.CHECKPOINT_COORDINATOR_RESET) {
            checkpointMonitorService.clearInProgress(jobId, pipelineId);
        }
    }
    /**
     * Processes a checkpoint acknowledgment from a task.
     *
     * <p>This method is invoked when a task successfully completes its checkpoint operation and
     * sends back an acknowledgment along with its state.
     *
     * <p>The coordinator performs the following actions:
     *
     * <ul>
     *   <li>Validates the existence of the corresponding {@link PendingCheckpoint}
     *   <li>Registers the task acknowledgment and associated states
     *   <li>Updates subtask execution status (e.g., RUNNING or SAVEPOINT_PREPARE_CLOSE)
     *   <li>Notifies the checkpoint monitor service, if available
     *   <li>Handles prepare-close logic for non-final checkpoints
     * </ul>
     *
     * <p>If the checkpoint has already been completed or discarded, the acknowledgment is safely
     * ignored.
     *
     * @param ackOperation the acknowledgment operation containing the checkpoint barrier, task
     *     location, and state snapshot
     */
    protected void acknowledgeTask(TaskAcknowledgeOperation ackOperation) {
        final long checkpointId = ackOperation.getBarrier().getId();
        final PendingCheckpoint pendingCheckpoint = pendingCheckpoints.get(checkpointId);
        if (pendingCheckpoint == null) {
            LOG.info("skip already ack checkpoint id: {}", checkpointId);
            return;
        }
        TaskLocation location = ackOperation.getTaskLocation();
        if (checkpointId == Barrier.PREPARE_CLOSE_BARRIER_ID
                && (ackOperation.getBarrier().getCheckpointType()
                                != CheckpointType.COMPLETED_POINT_TYPE
                        || pendingCheckpoint.getCheckpointType()
                                != CheckpointType.COMPLETED_POINT_TYPE
                        || pendingCheckpoint.getCheckpointTimestamp()
                                != ackOperation.getBarrier().getTimestamp()
                        || !plan.getPipelineSubtasks().contains(location))) {
            LOG.warn("Ignore stale final barrier {} for {}", ackOperation.getBarrier(), location);
            return;
        }
        LOG.debug(
                "task ack, task id: {}, pipeline id: {}, job id: {}, barrier: {}",
                location.getTaskID(),
                location.getPipelineId(),
                location.getJobId(),
                ackOperation.getBarrier().toString());

        pendingCheckpoint.acknowledgeTask(
                location,
                ackOperation.getStates(),
                pendingCheckpoint.getCheckpointType().isSavepoint()
                        ? SubtaskStatus.SAVEPOINT_PREPARE_CLOSE
                        : SubtaskStatus.RUNNING);

        if (checkpointMonitorService != null) {
            checkpointMonitorService.onCheckpointAcknowledge(
                    jobId,
                    plan.getPipelineId(),
                    pendingCheckpoint.getCheckpointId(),
                    pendingCheckpoint.getAcknowledgedSubtasks(),
                    pendingCheckpoint.getTotalSubtasks());
        }

        if (ackOperation.getBarrier().getCheckpointType().notFinalCheckpoint()
                && ackOperation.getBarrier().prepareClose(location)) {
            completedCloseIdleTask(location);
        }
    }

    /**
     * Completes a pending checkpoint after all required task acknowledgements have been received.
     *
     * <p>This method performs the finalization logic of a {@code PendingCheckpoint}, converting it
     * into a {@code CompletedCheckpoint}. The operation includes:
     *
     * <ul>
     *   <li>Logging checkpoint completion metadata (duration, trigger time, completion time)
     *   <li>Persisting serialized checkpoint state into the configured storage (when applicable)
     *   <li>Applying retention policy and deleting old checkpoints if necessary
     *   <li>Updating the latest completed checkpoint reference
     *   <li>Notifying monitoring services about checkpoint completion
     *   <li>Cleaning up internal pending checkpoint structures
     *   <li>Transitioning coordinator state if the job has finished
     * </ul>
     *
     * <p>Serialize storage and retention updates only. A completion RPC must never hold the
     * coordinator monitor needed by cancellation when a worker leaves.
     *
     * <p>If the checkpoint type is not marked as a completed-only checkpoint (e.g., not a final
     * checkpoint marker), its serialized state will be stored in the configured {@code
     * CheckpointStorage}. The retention mechanism removes older checkpoints based on {@code
     * maxRetainedCheckpoints}.
     *
     * <p>If the job execution is determined to be fully completed after this checkpoint, the
     * coordinator transitions to:
     *
     * <ul>
     *   <li>{@code SUSPEND} state if the checkpoint is a savepoint
     *   <li>{@code FINISHED} state otherwise
     * </ul>
     *
     * @param completedCheckpoint the fully acknowledged checkpoint to finalize and persist; must
     *     not be {@code null}
     * @throws RuntimeException if checkpoint state serialization or storage fails
     */
    public void completePendingCheckpoint(CompletedCheckpoint completed) {
        completePendingCheckpoint(
                checkpointCoordinatorFuture,
                pendingCheckpoints.get(completed.getCheckpointId()),
                completed);
    }

    void completePendingCheckpoint(
            CompletableFuture<CheckpointCoordinatorState> attempt,
            PendingCheckpoint pending,
            CompletedCheckpoint completed) {
        if (pending == null || !isCurrent(attempt, pending)) {
            return;
        }
        storeCompletedCheckpoint(attempt, pending, completed);
        synchronized (lock) {
            if (!isCurrent(attempt, pending)) {
                return;
            }
            latestCompletedCheckpoint = completed;
        }
        if (checkpointMonitorService != null) {
            checkpointMonitorService.onCheckpointCompleted(
                    completed, CheckpointMonitorService.calculateStateSize(completed));
        }
        if (!notifyCompleted(attempt, pending, completed)) {
            return;
        }
        synchronized (lock) {
            if (!isCurrent(attempt, pending)
                    || !pendingCheckpoints.remove(pending.getCheckpointId(), pending)) {
                return;
            }
            pendingCounter.decrementAndGet();
            lock.notifyAll();
        }
        pending.abortCheckpointTimeoutFutureWhenIsCompleted();
        if (completed.getCheckpointType().isFinalCheckpoint() && !completed.isRestored()) {
            CheckpointCoordinatorStatus status =
                    completed.getCheckpointType().isSavepoint()
                            ? CheckpointCoordinatorStatus.SUSPEND
                            : CheckpointCoordinatorStatus.FINISHED;
            finishAttempt(attempt, status);
        }
    }

    private void finishAttempt(
            CompletableFuture<CheckpointCoordinatorState> attempt,
            CheckpointCoordinatorStatus status) {
        if (!claimTermination(attempt)) {
            return;
        }
        cleanPendingCheckpoint(CheckpointCloseReason.CHECKPOINT_COORDINATOR_COMPLETED);
        updateStatus(status);
        attempt.complete(new CheckpointCoordinatorState(status, null));
    }

    private synchronized void storeCompletedCheckpoint(
            CompletableFuture<CheckpointCoordinatorState> attempt,
            PendingCheckpoint pending,
            CompletedCheckpoint completedCheckpoint) {
        if (!isCurrent(attempt, pending)) {
            return;
        }
        LOG.debug(
                "pending checkpoint completed, job id: {}, pipeline id: {}, checkpoint id: {}, "
                        + "cost: {}, trigger: {}, completed: {}",
                completedCheckpoint.getJobId(),
                completedCheckpoint.getPipelineId(),
                completedCheckpoint.getCheckpointId(),
                completedCheckpoint.getCompletedTimestamp()
                        - completedCheckpoint.getCheckpointTimestamp(),
                completedCheckpoint.getCheckpointTimestamp(),
                completedCheckpoint.getCompletedTimestamp());
        final long checkpointId = completedCheckpoint.getCheckpointId();
        completedCheckpointIds.addLast(String.valueOf(completedCheckpoint.getCheckpointId()));
        try {
            if (completedCheckpoint.getCheckpointType().notCompletedCheckpoint()) {
                byte[] states = serializer.serialize(completedCheckpoint);
                checkpointStorage.storeCheckPoint(
                        PipelineState.builder()
                                .checkpointId(checkpointId)
                                .jobId(String.valueOf(jobId))
                                .pipelineId(pipelineId)
                                .states(states)
                                .build());
            }
            if (completedCheckpointIds.size()
                                    % coordinatorConfig.getStorage().getMaxRetainedCheckpoints()
                            == 0
                    && completedCheckpointIds.size()
                                    / coordinatorConfig.getStorage().getMaxRetainedCheckpoints()
                            > 1) {
                List<String> needDeleteCheckpointId = new ArrayList<>();
                for (int i = 0;
                        i < coordinatorConfig.getStorage().getMaxRetainedCheckpoints();
                        i++) {
                    needDeleteCheckpointId.add(completedCheckpointIds.removeFirst());
                }
                checkpointStorage.deleteCheckpoint(
                        String.valueOf(completedCheckpoint.getJobId()),
                        String.valueOf(completedCheckpoint.getPipelineId()),
                        needDeleteCheckpointId);
            }
        } catch (Throwable e) {
            LOG.error("store checkpoint states failed.", e);
            sneakyThrow(e);
        }
    }

    public InvocationFuture<?>[] notifyCheckpointCompleted(CompletedCheckpoint checkpoint) {
        if (checkpoint.getCheckpointType().isSchemaChangeAfterCheckpoint()) {
            completeSchemaChangeAfterCheckpoint(checkpoint);
        }
        return plan.getPipelineSubtasks().stream()
                .map(
                        taskLocation ->
                                new CheckpointFinishedOperation(
                                        taskLocation, checkpoint.getCheckpointId(), true))
                .map(checkpointManager::sendOperationToMemberNode)
                .toArray(InvocationFuture[]::new);
    }

    public InvocationFuture<?>[] notifyCheckpointEnd(CompletedCheckpoint checkpoint) {
        if (checkpoint.getCheckpointType().isSchemaChangeCheckpoint()) {
            return plan.getPipelineSubtasks().stream()
                    .map(
                            taskLocation ->
                                    new CheckpointEndOperation(
                                            taskLocation, checkpoint.getCheckpointId(), true))
                    .map(checkpointManager::sendOperationToMemberNode)
                    .toArray(InvocationFuture[]::new);
        }
        return new InvocationFuture[0];
    }

    public boolean isCompleted() {
        if (recoveredFinal) {
            return true;
        }
        if (latestCompletedCheckpoint == null) {
            return false;
        }
        return latestCompletedCheckpoint.getCheckpointType().isFinalCheckpoint()
                && !latestCompletedCheckpoint.isRestored();
    }

    public boolean isNoErrorCompleted() {
        if (latestCompletedCheckpoint == null) {
            return false;
        }
        CheckpointCoordinatorStatus status =
                (CheckpointCoordinatorStatus) runningJobStateIMap.get(checkpointStateImapKey);
        return latestCompletedCheckpoint.getCheckpointType().isFinalCheckpoint()
                && (CheckpointCoordinatorStatus.FINISHED.equals(status)
                        || CheckpointCoordinatorStatus.SUSPEND.equals(status))
                && !latestCompletedCheckpoint.isRestored();
    }

    public boolean isEndOfSavePoint() {
        if (latestCompletedCheckpoint == null) {
            return false;
        }
        return latestCompletedCheckpoint.getCheckpointType().isSavepoint();
    }

    public PassiveCompletableFuture<CheckpointCoordinatorState>
            waitCheckpointCoordinatorComplete() {
        return new PassiveCompletableFuture<>(checkpointCoordinatorFuture);
    }

    /** Only one of success, cancellation and failure may clean up this execution. */
    private boolean claimTermination(CompletableFuture<CheckpointCoordinatorState> attempt) {
        synchronized (lock) {
            if (!isCurrent(attempt, null)) {
                return false;
            }
            shutdown = true;
            return true;
        }
    }

    public PassiveCompletableFuture<CheckpointCoordinatorState> cancelCheckpoint() {
        CompletableFuture<CheckpointCoordinatorState> attempt = checkpointCoordinatorFuture;
        if (claimTermination(attempt)) {
            invalidateFinalCheckpoint();
            cleanPendingCheckpoint(CheckpointCloseReason.PIPELINE_END);
            updateStatus(CheckpointCoordinatorStatus.CANCELED);
            attempt.complete(
                    new CheckpointCoordinatorState(CheckpointCoordinatorStatus.CANCELED, null));
        }
        return new PassiveCompletableFuture<>(attempt);
    }

    private synchronized void updateStatus(@NonNull CheckpointCoordinatorStatus targetStatus) {
        try {
            RetryUtils.retryWithException(
                    () -> {
                        Object currentStatus = runningJobStateIMap.get(checkpointStateImapKey);
                        if (currentStatus == null) {
                            LOG.warn(
                                    String.format(
                                            "%s has already been cleaned, skip persisting transition to %s",
                                            checkpointStateImapKey, targetStatus));
                            return null;
                        }
                        LOG.info(
                                "Turn {} state from {} to {}",
                                checkpointStateImapKey,
                                currentStatus,
                                targetStatus);
                        runningJobStateIMap.set(checkpointStateImapKey, targetStatus);
                        return null;
                    },
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            ExceptionUtil::isOperationNeedRetryException,
                            Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            LOG.warn(
                    "Set {} state {} to IMap failed, skip do it",
                    checkpointStateImapKey,
                    targetStatus);
        }
    }

    /**
     * Schedules a schema-change-before checkpoint if no schema change is currently in progress.
     *
     * <p>This method ensures that a dedicated checkpoint of type {@code
     * SCHEMA_CHANGE_BEFORE_POINT_TYPE} is triggered before applying a schema change. It uses an
     * atomic flag ({@code schemaChanging}) to guarantee that only one schema-change checkpoint is
     * scheduled at a time.
     *
     * <p>When invoked:
     *
     * <ul>
     *   <li>If no schema change is in progress, general checkpoint triggering is effectively paused
     *       and a schema-change-before checkpoint is scheduled immediately.
     *   <li>If a schema change checkpoint is already scheduled or in progress, the method logs a
     *       warning and does nothing.
     * </ul>
     *
     * <p>This mechanism guarantees state consistency and durability before modifying the pipeline
     * schema, preventing inconsistencies between operator state and structural changes.
     */
    protected void scheduleSchemaChangeBeforeCheckpoint() {
        if (schemaChanging.compareAndSet(false, true)) {
            LOG.info(
                    "stop trigger general-checkpoint "
                            + "because schema change in progress, job id: {}, pipeline id: {}.",
                    jobId,
                    pipelineId);
            LOG.info(
                    "schedule schema-change-before checkpoint, job id: {}, pipeline id: {}.",
                    jobId,
                    pipelineId);
            scheduleTriggerPendingCheckpoint(CheckpointType.SCHEMA_CHANGE_BEFORE_POINT_TYPE, 0);
        } else {
            LOG.warn(
                    "schema-change-before checkpoint is already scheduled, job id: {}, pipeline id: {}.",
                    jobId,
                    pipelineId);
        }
    }

    protected void scheduleSchemaChangeAfterCheckpoint() {
        if (schemaChanging.get()) {
            LOG.info(
                    "schedule schema-change-after checkpoint, job id: {}, pipeline id: {}.",
                    jobId,
                    pipelineId);
            scheduleTriggerPendingCheckpoint(CheckpointType.SCHEMA_CHANGE_AFTER_POINT_TYPE, 0);
        } else {
            LOG.warn(
                    "schema-change-after checkpoint is already scheduled, job id: {}, pipeline id: {}.",
                    jobId,
                    pipelineId);
        }
    }

    protected void completeSchemaChangeAfterCheckpoint(CompletedCheckpoint checkpoint) {
        if (schemaChanging.compareAndSet(true, false)) {
            LOG.info(
                    "completed schema-change-after checkpoint, job id: {}, pipeline id: {}, "
                            + "checkpoint id: {}.",
                    jobId,
                    pipelineId,
                    checkpoint.getCheckpointId());
            LOG.info(
                    "recover trigger general-checkpoint, job id: {}, pipeline id: {}, "
                            + "checkpoint id: {}.",
                    jobId,
                    pipelineId,
                    checkpoint.getCheckpointId());
            scheduleTriggerPendingCheckpoint(coordinatorConfig.getCheckpointInterval());
        } else {
            // A restored pipeline may re-notify the schema-change-after checkpoint that completed
            // before the failure. The schema change has already been finalized, so there is
            // nothing left to schedule and the duplicate notification must not fail the pipeline.
            LOG.info(
                    "ignore already completed schema-change-after checkpoint, job id: {}, "
                            + "pipeline id: {}, checkpoint id: {}.",
                    jobId,
                    pipelineId,
                    checkpoint.getCheckpointId());
        }
    }

    public String getCheckpointStateImapKey() {
        return checkpointStateImapKey;
    }

    public String getReadyToCloseImapKey() {
        return readyToCloseImapKey;
    }

    /** Only for test */
    @VisibleForTesting
    public PendingCheckpoint getSavepointPendingCheckpoint() {
        return savepointPendingCheckpoint;
    }

    @VisibleForTesting
    public Map<Long, SeaTunnelTaskState> getPipelineTaskStatus() {
        return pipelineTaskStatus;
    }
}
