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
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.exception.TaskGroupDeployException;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.dag.execution.ExecutionVertex;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.CancelTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;
import org.apache.seatunnel.engine.server.task.operation.DeployTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.ResolveTaskGroupExecutionOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.OperationTimeoutException;
import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.net.URL;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * PhysicalVertex is responsible for the scheduling and execution of a single task parallel Each
 * {@link org.apache.seatunnel.engine.server.dag.execution.ExecutionVertex} generates some
 * PhysicalVertex. And the number of PhysicalVertex equals the {@link
 * ExecutionVertex#getParallelism()}.
 */
@Slf4j
public class PhysicalVertex {

    private final TaskGroupLocation taskGroupLocation;

    private final String taskFullName;

    private final TaskGroupDefaultImpl taskGroup;

    private final FlakeIdGenerator flakeIdGenerator;

    private final List<Set<URL>> pluginJarsUrls;

    // List<Set<URL>> pluginJarsUrls is a collection of paths stored on the engine for all connector
    // Jar
    // packages and third-party Jar packages that the connector relies on.
    // All storage paths come from the unique identifier obtained after uploading the Jar package
    // through the client.
    // Set<ConnectorJarIdentifier> represents the set of the unique identifier of a Jar package
    // file,
    // which contains more information about the Jar package file, including the name of the
    // connector plugin using the current Jar, the type of the current Jar package, and so on.
    // TODO: Only use List<Set<ConnectorJarIdentifier>>to save more information about the Jar
    // package,
    // including the storage path of the Jar package on the server.
    private final List<Set<ConnectorJarIdentifier>> connectorJarIdentifiers;

    private final IMap<Object, Object> runningJobStateIMap;

    /**
     * When PhysicalVertex status turn to end, complete this future. And then the
     * waitForCompleteByPhysicalVertex in {@link SubPlan} whenComplete method will be called.
     */
    private CompletableFuture<TaskExecutionState> taskFuture;

    /**
     * Timestamps (in milliseconds as returned by {@code System.currentTimeMillis()} when the task
     * transitioned into a certain state. The index into this array is the ordinal of the enum
     * value, i.e. the timestamp when the graph went into state "RUNNING" is at {@code
     * stateTimestamps[RUNNING.ordinal()]}.
     */
    private final IMap<Object, Long[]> runningJobStateTimestampsIMap;

    private final NodeEngine nodeEngine;

    private JobMaster jobMaster;

    private volatile ExecutionState currExecutionState;

    /** The ID survives terminal reporting and is cleared only when this vertex is reset. */
    private volatile Long deploymentId;

    /**
     * Allocation read from the master's persisted slot map before submission or during recovery.
     * Keep this snapshot alongside the ID so a cancellation retry never follows a reassignment.
     */
    private volatile SlotProfile deploymentSlot;

    /** Guarded by the vertex monitor. Only an explicit pending reply starts reconciliation. */
    private boolean awaitingDeployment;

    /**
     * Returns the prefix used to remove a job's deployment records during final cleanup.
     *
     * @param jobId job whose task group records are being removed
     * @return a prefix delimited to exclude other jobs with longer decimal IDs
     */
    public static String executionIdPrefix(long jobId) {
        return "task_execution_id_" + jobId + "_";
    }

    /**
     * Identifies the deployment record shared by the original master and its successor.
     *
     * @param location stable task group location, reused across attempts
     * @return the key of the current execution ID in the running job state map
     * @throws NullPointerException if the location is null
     */
    public static String executionIdKey(TaskGroupLocation location) {
        return executionIdPrefix(location.getJobId())
                + location.getPipelineId()
                + "_"
                + location.getTaskGroupId();
    }

    /**
     * Returns a snapshot of the execution this vertex owns, including after termination. Capture it
     * once when issuing a command, since a pipeline reset may replace it concurrently.
     *
     * @return the deployment ID, or null before deployment or while recovering a legacy record
     */
    public Long currentDeploymentId() {
        return deploymentId;
    }

    public volatile boolean isRunning = false;

    /** The error throw by physicalVertex, should be set when physicalVertex throw error. */
    private AtomicReference<String> errorByPhysicalVertex = new AtomicReference<>();

    public PhysicalVertex(
            int subTaskGroupIndex,
            int parallelism,
            @NonNull TaskGroupDefaultImpl taskGroup,
            @NonNull FlakeIdGenerator flakeIdGenerator,
            int pipelineId,
            int totalPipelineNum,
            List<Set<URL>> pluginJarsUrls,
            List<Set<ConnectorJarIdentifier>> connectorJarIdentifiers,
            @NonNull JobImmutableInformation jobImmutableInformation,
            long initializationTimestamp,
            @NonNull NodeEngine nodeEngine,
            @NonNull IMap runningJobStateIMap,
            @NonNull IMap runningJobStateTimestampsIMap) {
        this.taskGroupLocation = taskGroup.getTaskGroupLocation();
        this.taskGroup = taskGroup;
        this.flakeIdGenerator = flakeIdGenerator;
        this.pluginJarsUrls = pluginJarsUrls;
        this.connectorJarIdentifiers = connectorJarIdentifiers;

        Long[] stateTimestamps = new Long[ExecutionState.values().length];
        if (runningJobStateTimestampsIMap.get(taskGroup.getTaskGroupLocation()) == null) {
            stateTimestamps[ExecutionState.INITIALIZING.ordinal()] = initializationTimestamp;
            runningJobStateTimestampsIMap.put(taskGroup.getTaskGroupLocation(), stateTimestamps);
        }

        if (runningJobStateIMap.get(taskGroupLocation) == null) {
            // we must update runningJobStateTimestampsIMap first and then can update
            // runningJobStateIMap
            stateTimestamps[ExecutionState.CREATED.ordinal()] = System.currentTimeMillis();
            runningJobStateTimestampsIMap.put(taskGroupLocation, stateTimestamps);

            runningJobStateIMap.put(taskGroupLocation, ExecutionState.CREATED);
        }

        this.nodeEngine = nodeEngine;
        this.taskFullName =
                String.format(
                        "Job (%s), Pipeline: [(%d/%d)], task: [%s (%d/%d)], taskGroupLocation: [%s]",
                        jobImmutableInformation.getJobId(),
                        pipelineId,
                        totalPipelineNum,
                        taskGroup.getTaskGroupName(),
                        subTaskGroupIndex + 1,
                        parallelism,
                        taskGroupLocation);

        this.taskFuture = new CompletableFuture<>();

        this.runningJobStateIMap = runningJobStateIMap;
        this.runningJobStateTimestampsIMap = runningJobStateTimestampsIMap;
        loadExecutionState();
    }

    /** A master can see the ID written just before the transition to DEPLOYING. */
    private void loadExecutionState() {
        this.currExecutionState = (ExecutionState) runningJobStateIMap.get(taskGroupLocation);
        if (currExecutionState == null || currExecutionState == ExecutionState.CREATED) {
            deploymentId = null;
        } else {
            deploymentId = (Long) runningJobStateIMap.get(executionIdKey(taskGroupLocation));
        }
    }

    /**
     * Rebuilds the completion future and verifies the recovered execution before resuming it. An
     * older record without an ID can be adopted only from its original slot assignment. A failed
     * worker query aborts recovery without declaring the execution absent.
     *
     * @return the future for the recovered or next execution of this vertex
     * @throws SeaTunnelEngineException if the worker cannot confirm its deployment state
     */
    public synchronized PassiveCompletableFuture<TaskExecutionState> initStateFuture() {
        this.taskFuture = new CompletableFuture<>();
        loadExecutionState();
        if (currExecutionState != null) {
            log.info(
                    String.format(
                            "The task %s is in state %s when init state future",
                            taskFullName, currExecutionState));
        }
        if (currExecutionState == ExecutionState.FAILING && deploymentId != null) {
            // Resume withdrawal on the original grant, even if the worker is still preparing.
            deploymentSlot = jobMaster.getOwnedSlotProfiles(taskGroupLocation);
        } else if (currExecutionState == ExecutionState.CANCELING
                || currExecutionState == ExecutionState.RUNNING
                || currExecutionState == ExecutionState.DEPLOYING) {
            recoverDeployment();
        }
        return new PassiveCompletableFuture<>(this.taskFuture);
    }

    public void restoreExecutionState() {
        startPhysicalVertex();
        stateProcess();
    }

    /**
     * Resolves an active attempt after a master switch. An identified cancellation must reach the
     * worker even before publication. A legacy cancellation first needs proof that its original
     * allocation still owns an execution.
     */
    private void recoverDeployment() {
        deploymentSlot = jobMaster.getOwnedSlotProfiles(taskGroupLocation);
        if (currExecutionState == ExecutionState.CANCELING) {
            if (deploymentId == null && !verifyDeploymentWithRetry(deploymentSlot)) {
                updateTaskState(ExecutionState.CANCELED);
            }
            return;
        }
        boolean published = verifyDeploymentWithRetry(deploymentSlot);
        if (published) {
            if (currExecutionState == ExecutionState.DEPLOYING) {
                updateTaskState(ExecutionState.RUNNING);
            }
        } else if (currExecutionState == ExecutionState.DEPLOYING && deploymentId != null) {
            // The worker may still be preparing this deployment. Cancel by ID before rescheduling.
            updateTaskState(ExecutionState.CANCELING);
        } else {
            updateTaskState(ExecutionState.FAILING);
        }
    }

    /** A timeout leaves the outcome unknown. Retry the query against the same allocation. */
    private boolean verifyDeploymentWithRetry(SlotProfile slot) {
        if (slot == null || nodeEngine.getClusterService().getMember(slot.getWorker()) == null) {
            return false;
        }
        try {
            return RetryUtils.retryWithException(
                    () -> verifyDeployment(slot),
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            ExceptionUtil::isOperationNeedRetryException,
                            Constant.OPERATION_RETRY_SLEEP));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new SeaTunnelEngineException(interrupted);
        } catch (Exception failure) {
            throw new SeaTunnelEngineException(
                    "Cannot recover deployment of " + taskGroupLocation, failure);
        }
    }

    /** Resolve a legacy ID once, without claiming a replacement at the same location. */
    private boolean verifyDeployment(SlotProfile slot) {
        if (deploymentId != null) {
            return checkTaskGroupIsExecuting(slot, deploymentId);
        }
        Long resolved =
                (Long)
                        queryWorker(
                                slot,
                                new ResolveTaskGroupExecutionOperation(taskGroupLocation, slot));
        if (resolved == null) {
            return false;
        }
        if (runningJobStateIMap.get(taskGroupLocation) != currExecutionState) {
            throw new SeaTunnelEngineException(
                    "Task state changed while recovering " + taskGroupLocation);
        }
        Object existing =
                runningJobStateIMap.putIfAbsent(executionIdKey(taskGroupLocation), resolved);
        if (existing != null && !resolved.equals(existing)) {
            throw new SeaTunnelEngineException(
                    "Deployment changed while recovering " + taskGroupLocation);
        }
        deploymentId = resolved;
        return true;
    }

    private boolean checkTaskGroupIsExecuting(SlotProfile slot, Long executionId) {
        return Boolean.TRUE.equals(
                queryWorker(
                        slot,
                        new CheckTaskGroupIsExecutingOperation(taskGroupLocation, executionId)));
    }

    private Object queryWorker(SlotProfile slot, Operation query) {
        try {
            return nodeEngine
                    .getOperationService()
                    .createInvocationBuilder(SeaTunnelServer.SERVICE_NAME, query, slot.getWorker())
                    .invoke()
                    .get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new SeaTunnelEngineException(interrupted);
        } catch (ExecutionException failure) {
            throw new SeaTunnelEngineException(
                    "Unable to verify deployment of " + taskGroupLocation, failure);
        }
    }

    private TaskDeployState deployOnLocal(@NonNull SlotProfile slotProfile) throws Exception {
        return deployInternal(
                taskGroupImmutableInformation -> {
                    SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
                    return server.getSlotService()
                            .getSlotContext(slotProfile)
                            .deployTask(taskGroupImmutableInformation);
                });
    }

    private TaskDeployState deployOnRemote(@NonNull SlotProfile slotProfile) {
        return deployInternal(
                taskGroupImmutableInformation -> {
                    try {
                        return (TaskDeployState)
                                NodeEngineUtil.sendOperationToMemberNode(
                                                nodeEngine,
                                                new DeployTaskOperation(
                                                        slotProfile,
                                                        nodeEngine
                                                                .getSerializationService()
                                                                .toData(
                                                                        taskGroupImmutableInformation)),
                                                slotProfile.getWorker())
                                        .get();
                    } catch (Exception e) {
                        if (getExecutionState().isEndState()) {
                            log.warn("Ignoring late deployment failure for {}", taskFullName, e);
                            return TaskDeployState.success();
                        }
                        if (ExceptionUtils.getRootException(e) instanceof OperationTimeoutException
                                && stillDeploying(taskGroupImmutableInformation.getExecutionId())) {
                            return resolveDeploymentTimeout(slotProfile, e);
                        }
                        return TaskDeployState.failed(e);
                    }
                });
    }

    /**
     * Resolves a lost reply without submitting the payload again. The worker may already be running
     * the group, still be resolving its classpath, or have yet to receive the request. Withdraw the
     * original grant before failing an unconfirmed attempt so that a delayed RPC cannot publish it
     * after the pipeline has moved on.
     */
    private TaskDeployState resolveDeploymentTimeout(SlotProfile slot, Exception timeout) {
        try {
            if (verifyDeploymentWithRetry(slot)) {
                return TaskDeployState.success();
            }
        } catch (SeaTunnelEngineException probeFailure) {
            timeout.addSuppressed(probeFailure);
        }
        // Persist the failure before asking the worker to stop. Acknowledging cancellation
        // does not mean the original preparation has returned its slot and loader references.
        makeTaskGroupFailing(timeout);
        return TaskDeployState.failed(timeout);
    }

    /**
     * Starts one deployment under the vertex monitor. Repeating the transition while the deployment
     * is in progress reuses its ID. A reset is required to start a new attempt.
     */
    public void makeTaskGroupDeploy() {
        updateTaskState(ExecutionState.DEPLOYING);
    }

    /**
     * Sends the current deployment to its assigned worker under the vertex monitor. A pending
     * request is never resubmitted. A caller must first enter {@link ExecutionState#DEPLOYING} so
     * that the request has a durable ID and a specific allocation.
     *
     * @param slotProfile allocation selected for this deployment
     * @return the worker's reply, or a failed result for a stale allocation or submission failure
     * @throws NullPointerException if the allocation is null
     */
    public synchronized TaskDeployState deploy(@NonNull SlotProfile slotProfile) {
        try {
            if (currExecutionState != ExecutionState.DEPLOYING
                    || deploymentId == null
                    || !slotProfile.equals(deploymentSlot)) {
                return TaskDeployState.failed(
                        new TaskGroupDeployException(
                                "No current deployment for "
                                        + taskGroupLocation
                                        + " on "
                                        + slotProfile));
            }
            if (awaitingDeployment) {
                return TaskDeployState.pending();
            }
            if (slotProfile.getWorker().equals(nodeEngine.getThisAddress())) {
                return deployOnLocal(slotProfile);
            } else {
                return deployOnRemote(slotProfile);
            }
        } catch (Throwable th) {
            return TaskDeployState.failed(th);
        }
    }

    private TaskDeployState deployInternal(
            Function<TaskGroupImmutableInformation, TaskDeployState> taskGroupConsumer) {
        TaskGroupImmutableInformation taskGroupImmutableInformation =
                getTaskGroupImmutableInformation();
        TaskDeployState state = taskGroupConsumer.apply(taskGroupImmutableInformation);
        if (stillDeploying(taskGroupImmutableInformation.getExecutionId())) {
            return finishDeployment(state);
        }
        return state;
    }

    /** Apply a reply only after the caller has verified the attempt that sent the request. */
    @VisibleForTesting
    synchronized TaskDeployState finishDeployment(TaskDeployState state) {
        if (state.isSuccess()) {
            updateTaskState(ExecutionState.RUNNING);
        } else if (state.isPending() && deploymentId != null && !awaitingDeployment) {
            awaitingDeployment = true;
            awaitDeployment(deploymentId);
        }
        return state;
    }

    /** A delayed reply must not revive a canceled attempt or affect a replacement execution. */
    private boolean stillDeploying(Long expectedId) {
        return isRunning
                && currExecutionState == ExecutionState.DEPLOYING
                && expectedId != null
                && expectedId.equals(deploymentId)
                && runningJobStateIMap.get(taskGroupLocation) == ExecutionState.DEPLOYING
                && expectedId.equals(runningJobStateIMap.get(executionIdKey(taskGroupLocation)));
    }

    /** Only the worker can declare a deployment pending. Never resubmit its payload on timeout. */
    private void awaitDeployment(long executionId) {
        java.util.concurrent.CompletableFuture.delayedExecutor(
                        1, TimeUnit.SECONDS, CompletableFuture.EXECUTOR)
                .execute(() -> reconcileDeployment(executionId));
    }

    /**
     * Probe outside the vertex monitor so cancellation and terminal notifications can proceed. A
     * negative probe can mean that publication is still pending. Only a positive match advances the
     * state, and a terminal report or cancellation stops further probes.
     *
     * @param executionId ID captured when the worker accepted this request
     */
    private void reconcileDeployment(long executionId) {
        try {
            if (!stillDeploying(executionId)) {
                return;
            }
            SlotProfile slot = deploymentSlot;
            boolean published = slot != null && checkTaskGroupIsExecuting(slot, executionId);
            synchronized (this) {
                if (!awaitingDeployment || !stillDeploying(executionId)) {
                    return;
                }
                if (!published) {
                    awaitDeployment(executionId);
                    return;
                }
                updateTaskState(ExecutionState.RUNNING);
            }
        } catch (RuntimeException unavailable) {
            log.warn("Cannot confirm {} execution {}", taskGroupLocation, executionId, unavailable);
            if (isRunning && nodeEngine.isRunning() && Objects.equals(deploymentId, executionId)) {
                awaitDeployment(executionId);
            }
            return;
        }
        // SubPlan deploys its vertices while holding its own monitor. Never reverse that order.
        for (SubPlan pipeline : jobMaster.getPhysicalPlan().getPipelineList()) {
            if (pipeline.getPipelineLocation().equals(taskGroupLocation.getPipelineLocation())) {
                pipeline.confirmDeployment();
                return;
            }
        }
    }

    /**
     * Serializes the task group with the ID already assigned to its deployment. A diagnostic
     * snapshot taken before deployment has a temporary ID and does not create an attempt.
     *
     * @return the serialized tasks and the execution ID captured before serialization
     */
    @VisibleForTesting
    public TaskGroupImmutableInformation getTaskGroupImmutableInformation() {
        Long executionId = deploymentId;
        if (executionId == null) {
            executionId = flakeIdGenerator.newId();
        }
        List<Data> tasksData =
                this.taskGroup.getTasks().stream()
                        .map(task -> (Data) nodeEngine.getSerializationService().toData(task))
                        .collect(Collectors.toList());
        return new TaskGroupImmutableInformation(
                this.taskGroup.getTaskGroupLocation().getJobId(),
                executionId,
                this.taskGroup.getTaskGroupType(),
                this.taskGroup.getTaskGroupLocation(),
                this.taskGroup.getTaskGroupName(),
                tasksData,
                this.pluginJarsUrls,
                this.connectorJarIdentifiers);
    }

    @VisibleForTesting
    public TaskGroup getTaskGroup() {
        return taskGroup;
    }

    /**
     * Recognizes a FINISHED group containing only unbounded sources (and optional downstream
     * tasks). During restore of a RUNNING pipeline with RUNNING coordinators, this is the shape of
     * an idle-closed reader group; it does not prove the original reason for closure.
     *
     * @param executionState state read once by {@code SubPlan#isRecoverableRunningState} for this
     *     vertex; the coordinator re-reads the IMap in its own restore step
     */
    @VisibleForTesting
    boolean isRecoverableFinishedStateForRunningPipelineRestore(ExecutionState executionState) {
        if (!ExecutionState.FINISHED.equals(executionState)) {
            return false;
        }
        boolean hasSource = false;
        for (Task task : taskGroup.getTasks()) {
            if (task instanceof SourceSeaTunnelTask) {
                hasSource = true;
                if (!((SourceSeaTunnelTask<?, ?>) task).isUnboundedSourceTask()) {
                    return false;
                }
            }
        }
        return hasSource;
    }

    public synchronized void updateTaskState(@NonNull ExecutionState targetState) {
        try {
            ExecutionState current = (ExecutionState) runningJobStateIMap.get(taskGroupLocation);
            if (current == null) {
                log.warn(
                        "{} current state is null, skip transition to {}. Task execution location: {}",
                        taskFullName,
                        targetState,
                        taskGroupLocation);
                return;
            }
            log.debug(
                    String.format(
                            "Try to update the task %s state from %s to %s",
                            taskFullName, current, targetState));

            if (current.equals(targetState)) {
                log.info(
                        "{} current state equals target state: {}, skip",
                        taskFullName,
                        targetState);
                return;
            }

            // consistency check
            if (current.isEndState()) {
                String message = "Task is trying to leave terminal state " + current;
                log.error(message);
                return;
            }

            if (targetState == ExecutionState.DEPLOYING && current != ExecutionState.CREATED) {
                return;
            }
            // Allocate once outside the retry. A successor seeing DEPLOYING must already be
            // able to reconstruct this exact attempt after an acknowledgement is lost.
            final Long nextId;
            if (targetState == ExecutionState.DEPLOYING) {
                deploymentSlot = jobMaster.getOwnedSlotProfiles(taskGroupLocation);
                nextId = flakeIdGenerator.newId();
            } else {
                nextId = null;
            }
            RetryUtils.retryWithException(
                    () -> {
                        updateStateTimestamps(targetState);
                        if (runningJobStateIMap.get(taskGroupLocation) != null) {
                            if (nextId != null) {
                                runningJobStateIMap.set(executionIdKey(taskGroupLocation), nextId);
                            }
                            runningJobStateIMap.set(taskGroupLocation, targetState);
                        }
                        return null;
                    },
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            ExceptionUtil::isOperationNeedRetryException,
                            Constant.OPERATION_RETRY_SLEEP));
            if (nextId != null) {
                deploymentId = nextId;
            }
            awaitingDeployment = false;
            this.currExecutionState = targetState;
            log.info(
                    String.format(
                            "%s turned from state %s to %s.", taskFullName, current, targetState));
            stateProcess();
        } catch (Exception e) {
            log.error(ExceptionUtils.getMessage(e));
            if (!targetState.equals(ExecutionState.FAILING)) {
                makeTaskGroupFailing(e);
            }
        }
    }

    /**
     * Requests cancellation and publishes any terminal result received while state processing was
     * stopped for pipeline restore.
     */
    public synchronized void cancel() {
        if (currExecutionState == ExecutionState.FAILING) {
            // Withdrawal is already in progress. SubPlan owns user cancellation precedence.
            return;
        }
        if (!getExecutionState().isEndState()) {
            updateTaskState(ExecutionState.CANCELING);
        } else if (!taskFuture.isDone()) {
            // A late terminal callback may arrive before this vertex resumes. Its new completion
            // future still needs to be resolved without changing the terminal state.
            stateProcess();
        }
    }

    /** An accepted cancellation completes asynchronously through the original worker report. */
    private void stopExecution(ExecutionState terminalState) {
        if (!requestCancellation() && !taskFuture.isDone()) {
            updateTaskState(terminalState);
        }
    }

    /**
     * Stops admission on the original allocation without choosing the vertex's terminal state.
     *
     * @return whether the worker still owns an attempt that can send a terminal report
     */
    private boolean requestCancellation() {
        // Never look up the location again on retry. A later deployment can reuse its slot.
        Long executionId = deploymentId;
        SlotProfile slot = deploymentSlot;
        if (executionId == null || slot == null) {
            return false;
        }
        int i = 0;
        // A missing acknowledgement cannot prove that a still-live worker stopped this attempt.
        Address executionAddress = slot.getWorker();
        while (!taskFuture.isDone()
                && executionAddress != null
                && nodeEngine.getClusterService().getMember(executionAddress) != null) {
            try {
                i++;
                log.info(
                        String.format(
                                "Send cancel %s operator to member %s",
                                taskFullName, executionAddress));
                Object active =
                        nodeEngine
                                .getOperationService()
                                .createInvocationBuilder(
                                        Constant.SEATUNNEL_SERVICE_NAME,
                                        new CancelTaskOperation(
                                                taskGroupLocation, executionId, slot),
                                        executionAddress)
                                .invoke()
                                .get();
                return Boolean.TRUE.equals(active);
            } catch (Exception e) {
                log.warn(
                        String.format(
                                "%s cancel failed with Exception: %s, retry %s",
                                this.getTaskFullName(), ExceptionUtils.getMessage(e), i));
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException ex) {
                    throw new RuntimeException(ex);
                }
            }
        }

        return false;
    }

    private void updateStateTimestamps(@NonNull ExecutionState targetState) {
        // we must update runningJobStateTimestampsIMap first and then can update
        // runningJobStateIMap
        Long[] stateTimestamps = runningJobStateTimestampsIMap.get(taskGroupLocation);
        if (stateTimestamps == null) {
            log.warn(
                    "{} state timestamps have already been cleaned, skip persisting transition to {}",
                    taskFullName,
                    targetState);
            return;
        }
        stateTimestamps[targetState.ordinal()] = System.currentTimeMillis();
        runningJobStateTimestampsIMap.set(taskGroupLocation, stateTimestamps);
    }

    public ExecutionState getExecutionState() {
        return currExecutionState;
    }

    private void resetExecutionState() {
        synchronized (this) {
            ExecutionState executionState = getExecutionState();
            if (!executionState.isEndState()) {
                String message =
                        String.format(
                                "%s reset state failed, only end state can be reset, current is %s",
                                getTaskFullName(), executionState);
                log.error(message);
                throw new IllegalStateException(message);
            }
            try {
                RetryUtils.retryWithException(
                        () -> {
                            updateStateTimestamps(ExecutionState.CREATED);
                            runningJobStateIMap.delete(executionIdKey(taskGroupLocation));
                            runningJobStateIMap.set(taskGroupLocation, ExecutionState.CREATED);
                            // reset the errorByPhysicalVertex
                            errorByPhysicalVertex = new AtomicReference<>();
                            return null;
                        },
                        new RetryUtils.RetryMaterial(
                                Constant.OPERATION_RETRY_TIME,
                                true,
                                ExceptionUtil::isOperationNeedRetryException,
                                Constant.OPERATION_RETRY_SLEEP));
            } catch (Exception e) {
                log.warn(ExceptionUtils.getMessage(e));
                // If master/worker node done, The job will restore and fix the state from
                // TaskExecutionService
                log.warn(
                        String.format(
                                "Set %s state %s to Imap failed, skip.",
                                getTaskFullName(), ExecutionState.CREATED));
            }
            deploymentId = null;
            deploymentSlot = null;
            awaitingDeployment = false;
            this.currExecutionState = ExecutionState.CREATED;
            log.info(String.format("%s turn to state %s.", taskFullName, ExecutionState.CREATED));
        }
    }

    public void reset() {
        resetExecutionState();
    }

    public String getTaskFullName() {
        return taskFullName;
    }

    /**
     * Applies a local terminal decision, such as completion forced by a final checkpoint. Local
     * decisions can precede deployment. Worker reports must use {@link
     * #tryUpdateStateByExecutionService(TaskExecutionState)} before releasing a slot.
     *
     * @param taskExecutionState terminal decision or an identified worker report
     * @throws SeaTunnelEngineException if the supplied state is not terminal
     */
    public synchronized void updateStateByExecutionService(TaskExecutionState taskExecutionState) {
        if (taskExecutionState.getExecutionId() != null) {
            tryUpdateStateByExecutionService(taskExecutionState);
            return;
        }
        applyTerminalState(taskExecutionState);
    }

    /**
     * Accepts the first terminal report for the current deployment. The vertex monitor orders this
     * check with cancellation, reset and redeployment. The persisted identity also guards against
     * an older master processing a reply after its successor has replaced the execution.
     *
     * @param report worker result with its original deployment ID, absent on legacy workers
     * @return true only when the report performed the terminal transition and its slot can be
     *     released. Duplicate reports, old attempts and reports before deployment return false.
     * @throws SeaTunnelEngineException if the supplied state is not terminal
     */
    public synchronized boolean tryUpdateStateByExecutionService(TaskExecutionState report) {
        if (!taskGroupLocation.equals(report.getTaskGroupLocation())
                || currExecutionState == null
                || currExecutionState == ExecutionState.CREATED
                || currExecutionState == ExecutionState.INITIALIZING
                || currExecutionState.isEndState()
                || !Objects.equals(deploymentId, report.getExecutionId())
                || runningJobStateIMap.get(taskGroupLocation) != currExecutionState
                || !Objects.equals(
                        deploymentId, runningJobStateIMap.get(executionIdKey(taskGroupLocation)))) {
            return false;
        }
        applyTerminalState(report);
        return currExecutionState.isEndState();
    }

    private void applyTerminalState(TaskExecutionState taskExecutionState) {
        if (!taskExecutionState.getExecutionState().isEndState()) {
            throw new SeaTunnelEngineException(
                    String.format(
                            "The state must be end state from ExecutionService, can not be %s",
                            taskExecutionState.getExecutionState()));
        }
        errorByPhysicalVertex.compareAndSet(null, taskExecutionState.getThrowableMsg());
        // After a deployment timeout the worker reports how it stopped. The master's
        // original failure still determines the outcome and whether the pipeline can retry.
        if (currExecutionState == ExecutionState.FAILING) {
            updateTaskState(ExecutionState.FAILED);
        } else {
            updateTaskState(taskExecutionState.getExecutionState());
        }
    }

    public synchronized void forceStop() {
        ExecutionState executionState = getExecutionState();
        if (executionState == null || executionState.isEndState()) {
            return;
        }
        requestCancellation();
        if (!taskFuture.isDone()) {
            updateTaskState(ExecutionState.CANCELED);
        }
    }

    /**
     * Returns the worker of the captured allocation, falling back to the master's assignment before
     * this vertex has started.
     *
     * @return the worker address, or null when no slot has been assigned
     */
    public Address getCurrentExecutionAddress() {
        SlotProfile ownedSlotProfiles = deploymentSlot;
        if (ownedSlotProfiles == null) {
            ownedSlotProfiles = jobMaster.getOwnedSlotProfiles(taskGroupLocation);
        }
        if (ownedSlotProfiles == null) {
            return null;
        }
        return ownedSlotProfiles.getWorker();
    }

    public TaskGroupLocation getTaskGroupLocation() {
        return taskGroupLocation;
    }

    public void setJobMaster(JobMaster jobMaster) {
        this.jobMaster = jobMaster;
    }

    public void startPhysicalVertex() {
        isRunning = true;
        log.info(String.format("%s state process is start", taskFullName));
    }

    public void stopPhysicalVertex() {
        isRunning = false;
        log.info(String.format("%s state process is stopped", taskFullName));
    }

    public synchronized void stateProcess() {
        if (!isRunning) {
            log.warn(String.format("%s state process is not start", taskFullName));
            return;
        }
        switch (getExecutionState()) {
            case INITIALIZING:
            case CREATED:
            case RUNNING:
                break;
            case DEPLOYING:
                Long requestedId = deploymentId;
                TaskDeployState deployState = deploy(deploymentSlot);
                if (!deployState.isPending()
                        && !deployState.isSuccess()
                        && stillDeploying(requestedId)) {
                    // A definitive rejection leaves no worker execution to withdraw.
                    errorByPhysicalVertex.compareAndSet(null, deployState.getThrowableMsg());
                    updateTaskState(ExecutionState.FAILED);
                }
                break;
            case FAILING:
                stopExecution(ExecutionState.FAILED);
                break;
            case CANCELING:
                stopExecution(ExecutionState.CANCELED);
                break;
            case FINISHED:
            case CANCELED:
            case FAILED:
                stopPhysicalVertex();
                if (currExecutionState == ExecutionState.FAILED) {
                    log.error("{} failed with {}", taskFullName, errorByPhysicalVertex.get());
                }
                TaskExecutionState terminal =
                        new TaskExecutionState(
                                taskGroupLocation, currExecutionState, errorByPhysicalVertex.get());
                if (deploymentId != null) {
                    terminal = terminal.withExecutionId(deploymentId);
                }
                taskFuture.complete(terminal);
                return;
            default:
                throw new IllegalArgumentException(
                        "Unknown TaskGroup State: " + getExecutionState());
        }
    }

    public void makeTaskGroupFailing(Throwable err) {
        errorByPhysicalVertex.compareAndSet(null, ExceptionUtils.getMessage(err));
        updateTaskState(ExecutionState.FAILING);
    }
}
