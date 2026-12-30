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
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.net.URL;
import java.util.List;
import java.util.Map;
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

    public volatile boolean isRunning = false;

    /** The error throw by physicalVertex, should be set when physicalVertex throw error. */
    private AtomicReference<String> errorByPhysicalVertex = new AtomicReference<>();

    // Persisted during reset() to durably fence the previous attempt across a master switch
    // before the replacement attempt ID is published.
    private static final long AWAITING_DEPLOYMENT_EXECUTION_ID = -1L;

    /**
     * The distributed state survives a master switch. Older deployments have no recorded ID and
     * retain the legacy reattachment behavior until the next deployment.
     */
    private volatile Long currentExecutionId;

    // A reset must fence the previous attempt even before the replacement is dispatched.
    private volatile boolean awaitingDeployment;

    public Long currentDeploymentId() {
        return awaitingDeployment ? null : currentExecutionId;
    }

    public static String executionIdPrefix(long jobId) {
        return "task_execution_id_" + jobId + "_";
    }

    public static String executionIdKey(TaskGroupLocation location) {
        return executionIdPrefix(location.getJobId())
                + location.getPipelineId()
                + "_"
                + location.getTaskGroupId();
    }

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

        this.runningJobStateIMap = runningJobStateIMap;
        this.runningJobStateTimestampsIMap = runningJobStateTimestampsIMap;
        loadExecutionIdentity();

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
    }

    private void loadExecutionIdentity() {
        this.currExecutionState = (ExecutionState) runningJobStateIMap.get(taskGroupLocation);
        Long persistedExecutionId =
                (Long) runningJobStateIMap.get(executionIdKey(taskGroupLocation));
        if (Long.valueOf(AWAITING_DEPLOYMENT_EXECUTION_ID).equals(persistedExecutionId)) {
            this.currentExecutionId = null;
            this.awaitingDeployment = true;
        } else {
            this.currentExecutionId = persistedExecutionId;
            this.awaitingDeployment =
                    currentExecutionId != null && currExecutionState == ExecutionState.CREATED;
        }
    }

    public PassiveCompletableFuture<TaskExecutionState> initStateFuture() {
        this.taskFuture = new CompletableFuture<>();
        loadExecutionIdentity();
        if (currExecutionState != null) {
            log.info(
                    String.format(
                            "The task %s is in state %s when init state future",
                            taskFullName, currExecutionState));
        }
        // Recovery may observe a released process while the Worker still owns its terminal RPC.
        if ((currExecutionState == ExecutionState.RUNNING
                        || currExecutionState == ExecutionState.DEPLOYING)
                && !checkTaskGroupIsExecuting(taskGroupLocation, currentExecutionId)) {
            updateTaskState(ExecutionState.FAILING);
        }
        return new PassiveCompletableFuture<>(this.taskFuture);
    }

    public void restoreExecutionState() {
        startPhysicalVertex();
        stateProcess();
    }

    private boolean checkTaskGroupIsExecuting(
            TaskGroupLocation taskGroupLocation, Long expectedId) {
        try {
            Object response = probeTaskGroup(taskGroupLocation, expectedId);
            return Boolean.TRUE.equals(response)
                    || (expectedId != null && expectedId.equals(response));
        } catch (InterruptedException | ExecutionException e) {
            log.error("Could not check execution of {}", taskGroupLocation, e);
            return false;
        }
    }

    private Object probeTaskGroup(TaskGroupLocation taskGroupLocation, Long expectedId)
            throws InterruptedException, ExecutionException {
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        SlotProfile slotProfile =
                getOwnedSlotProfilesByTaskGroup(taskGroupLocation, ownedSlotProfilesIMap);
        if (null != slotProfile) {
            Address worker = slotProfile.getWorker();
            Member member = nodeEngine.getClusterService().getMember(worker);
            if (member == null
                    || !SlotProfile.issuedBy(slotProfile.getSequence(), member.getUuid())) {
                log.warn(
                        "The node:{} running the taskGroup {} no longer exists, return false.",
                        worker.toString(),
                        taskGroupLocation);
                return Boolean.FALSE;
            }
            InvocationFuture<Object> invoke =
                    nodeEngine
                            .getOperationService()
                            .createInvocationBuilder(
                                    SeaTunnelServer.SERVICE_NAME,
                                    new CheckTaskGroupIsExecutingOperation(
                                            taskGroupLocation, expectedId),
                                    worker)
                            .invoke();
            return invoke.get();
        }
        return Boolean.FALSE;
    }

    /** An unanswered deploy must not release the slot or start a second execution. */
    private void awaitDeployment(long executionId) {
        java.util.concurrent.CompletableFuture.delayedExecutor(
                        1, TimeUnit.SECONDS, CompletableFuture.EXECUTOR)
                .execute(() -> reconcileDeployment(executionId));
    }

    private boolean stillDeploying(long executionId) {
        return isRunning
                && jobMaster.isActive()
                && currExecutionState == ExecutionState.DEPLOYING
                && Long.valueOf(executionId).equals(currentDeploymentId());
    }

    private void reconcileDeployment(long executionId) {
        if (!stillDeploying(executionId)) {
            return;
        }
        Object result = null;
        try {
            // The terminal notification must be able to acquire the vertex lock while we wait.
            result = probeTaskGroup(taskGroupLocation, executionId);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception unavailable) {
            log.warn(
                    "Cannot confirm deployment of {} execution {}",
                    taskGroupLocation,
                    executionId,
                    unavailable);
        }
        synchronized (this) {
            if (!stillDeploying(executionId)) {
                return;
            }
            if (Boolean.TRUE.equals(result)) {
                updateTaskState(ExecutionState.RUNNING);
            } else if (result == null || Long.valueOf(executionId).equals(result)) {
                awaitDeployment(executionId);
            } else {
                makeTaskGroupFailing(
                        new TaskGroupDeployException(
                                "Worker no longer owns "
                                        + taskGroupLocation
                                        + " execution "
                                        + executionId));
            }
        }
    }

    private SlotProfile getOwnedSlotProfilesByTaskGroup(
            TaskGroupLocation taskGroupLocation,
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap) {
        PipelineLocation pipelineLocation = taskGroupLocation.getPipelineLocation();
        try {
            return ownedSlotProfilesIMap.get(pipelineLocation).get(taskGroupLocation);
        } catch (NullPointerException ignore) {
        }
        return null;
    }

    private TaskDeployState deployOnLocal(@NonNull SlotProfile slotProfile) throws Exception {
        return deployInternal(
                taskGroupImmutableInformation -> {
                    SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
                    var tasks =
                            server.getSlotService()
                                    .getSlotContext(slotProfile)
                                    .getTaskExecutionService();
                    return jobMaster.isActive()
                            ? tasks.deployAllocated(
                                    taskGroupImmutableInformation, slotProfile.getSequence())
                            : retiredDeployment();
                });
    }

    private TaskDeployState deployOnRemote(@NonNull SlotProfile slotProfile) {
        return deployInternal(
                taskGroupImmutableInformation -> {
                    try {
                        DeployTaskOperation operation =
                                new DeployTaskOperation(
                                        slotProfile,
                                        nodeEngine
                                                .getSerializationService()
                                                .toData(taskGroupImmutableInformation));
                        if (!jobMaster.isActive()) {
                            return retiredDeployment();
                        }
                        return (TaskDeployState)
                                NodeEngineUtil.sendOperationToMemberNode(
                                                nodeEngine, operation, slotProfile.getWorker())
                                        .get();
                    } catch (Exception e) {
                        if (getExecutionState().isEndState()) {
                            log.warn(ExceptionUtils.getMessage(e));
                            log.warn(
                                    String.format(
                                            "%s deploy error, but the state is already in end state %s, skip this error",
                                            getTaskFullName(), currExecutionState));
                            return TaskDeployState.success();
                        } else {
                            return TaskDeployState.failed(e);
                        }
                    }
                });
    }

    public void makeTaskGroupDeploy() {
        updateTaskState(ExecutionState.DEPLOYING);
    }

    // This method must not throw an exception
    public TaskDeployState deploy(@NonNull SlotProfile slotProfile) {
        try {
            if (slotProfile.getWorker().equals(nodeEngine.getThisAddress())) {
                return deployOnLocal(slotProfile);
            } else {
                return deployOnRemote(slotProfile);
            }
        } catch (Throwable th) {
            return TaskDeployState.failed(th);
        }
    }

    private TaskDeployState retiredDeployment() {
        return TaskDeployState.failed(
                new java.util.concurrent.CancellationException(
                        "Job master retired during deployment of " + taskGroupLocation));
    }

    private TaskDeployState deployInternal(
            Function<TaskGroupImmutableInformation, TaskDeployState> taskGroupConsumer) {
        if (!jobMaster.isActive()) {
            return retiredDeployment();
        }
        TaskGroupImmutableInformation deployment = getTaskGroupImmutableInformation();
        // The normal transition publishes the ID before DEPLOYING. Only legacy recovery
        // lacks one. Rewriting it during replay can overwrite a newer owner's attempt.
        long executionId = deployment.getExecutionId();
        if (currentExecutionId == null || currentExecutionId != executionId) {
            if (!jobMaster.isActive()) {
                return retiredDeployment();
            }
            runningJobStateIMap.set(executionIdKey(taskGroupLocation), executionId);
            currentExecutionId = executionId;
            awaitingDeployment = false;
        }
        TaskDeployState state = taskGroupConsumer.apply(deployment);
        return jobMaster.isActive() ? finishDeployment(state) : retiredDeployment();
    }

    @VisibleForTesting
    TaskDeployState finishDeployment(TaskDeployState state) {
        if (state.isSuccess()) {
            updateTaskState(ExecutionState.RUNNING);
        }
        return state;
    }

    @VisibleForTesting
    public TaskGroupImmutableInformation getTaskGroupImmutableInformation() {
        List<Data> tasksData =
                this.taskGroup.getTasks().stream()
                        .map(task -> (Data) nodeEngine.getSerializationService().toData(task))
                        .collect(Collectors.toList());
        return new TaskGroupImmutableInformation(
                this.taskGroup.getTaskGroupLocation().getJobId(),
                // A master can lose the deploy acknowledgement after the worker accepted this
                // attempt. Replay the same identity until reset explicitly starts a new attempt.
                currExecutionState == ExecutionState.DEPLOYING
                                && currentExecutionId != null
                                && !awaitingDeployment
                        ? currentExecutionId
                        : flakeIdGenerator.newId(),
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

            Long deployingExecutionId =
                    targetState == ExecutionState.DEPLOYING ? flakeIdGenerator.newId() : null;

            // now do the actual state transition
            RetryUtils.retryWithException(
                    () -> {
                        updateStateTimestamps(targetState);
                        if (runningJobStateIMap.get(taskGroupLocation) != null) {
                            if (deployingExecutionId != null) {
                                // Publish the new attempt identity before DEPLOYING becomes
                                // visible so a master switch between the two writes never pairs
                                // DEPLOYING with the previous attempt's ID.
                                runningJobStateIMap.set(
                                        executionIdKey(taskGroupLocation), deployingExecutionId);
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
            if (deployingExecutionId != null) {
                this.currentExecutionId = deployingExecutionId;
                this.awaitingDeployment = false;
            }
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
        if (getExecutionState() == ExecutionState.CANCELING && !taskFuture.isDone()) {
            // A master switch may interrupt the original cancellation before its RPC.
            stateProcess();
        } else if (!getExecutionState().isEndState()) {
            updateTaskState(ExecutionState.CANCELING);
        } else if (!taskFuture.isDone()) {
            // A late terminal callback may arrive before this vertex resumes. Its new completion
            // future still needs to be resolved without changing the terminal state.
            stateProcess();
        }
    }

    private void noticeTaskExecutionServiceCancel() {
        // Probing before cancellation would let a delayed deployment start after a negative reply.
        Long expectedId = currentDeploymentId();
        if (expectedId == null) {
            updateTaskState(ExecutionState.CANCELED);
            return;
        }
        int i = 0;
        SlotProfile assigned = jobMaster.getOwnedSlotProfiles(taskGroupLocation);
        while (!taskFuture.isDone() && assigned != null) {
            Address executionAddress = assigned.getWorker();
            Member member = nodeEngine.getClusterService().getMember(executionAddress);
            if (member == null || !SlotProfile.issuedBy(assigned.getSequence(), member.getUuid())) {
                break;
            }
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
                                                taskGroupLocation,
                                                expectedId,
                                                assigned.getSequence()),
                                        executionAddress)
                                .invoke()
                                .get();
                if (Boolean.FALSE.equals(active)) {
                    updateTaskState(ExecutionState.CANCELED);
                }
                return;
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
            if (!assigned.equals(jobMaster.getOwnedSlotProfiles(taskGroupLocation))) {
                break;
            }
        }

        if (!taskFuture.isDone() && ExecutionState.CANCELING.equals(getExecutionState())) {
            log.warn(
                    "{} cancel did not receive a terminal callback before member {} became unavailable, mark task as CANCELED locally.",
                    taskFullName,
                    assigned == null ? null : assigned.getWorker());
            updateTaskState(ExecutionState.CANCELED);
        }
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
                            // Fence the previous attempt durably before resetting to CREATED so
                            // no master switch window can leave DEPLOYING paired with an old ID.
                            runningJobStateIMap.set(
                                    executionIdKey(taskGroupLocation),
                                    AWAITING_DEPLOYMENT_EXECUTION_ID);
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
            this.currentExecutionId = null;
            awaitingDeployment = true;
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

    public synchronized boolean updateStateByExecutionService(
            TaskExecutionState taskExecutionState) {
        if (!taskExecutionState.getExecutionState().isEndState()) {
            throw new SeaTunnelEngineException(
                    String.format(
                            "The state must be end state from ExecutionService, can not be %s",
                            taskExecutionState.getExecutionState()));
        }
        Long reportedExecutionId = taskExecutionState.getExecutionId();
        if (reportedExecutionId != null) {
            // A new run can reuse a location before its first ID is published. Once a
            // legacy task is RUNNING, absence of the key must not suppress its terminal.
            if (currExecutionState == ExecutionState.CREATED
                    || awaitingDeployment
                    || (currentExecutionId != null
                            && !currentExecutionId.equals(reportedExecutionId))) {
                log.warn(
                        "{} ignoring stale terminal state {} for executionId {} (current executionId={})",
                        taskFullName,
                        taskExecutionState.getExecutionState(),
                        reportedExecutionId,
                        currentExecutionId);
                return false;
            }
        }
        errorByPhysicalVertex.compareAndSet(null, taskExecutionState.getThrowableMsg());
        updateTaskState(taskExecutionState.getExecutionState());
        return true;
    }

    public synchronized void forceStop() {
        ExecutionState executionState = getExecutionState();
        if (executionState == null || executionState.isEndState()) {
            return;
        }
        noticeTaskExecutionServiceCancel();
        if (!taskFuture.isDone()) {
            updateTaskState(ExecutionState.CANCELED);
        }
    }

    public Address getCurrentExecutionAddress() {
        SlotProfile ownedSlotProfiles = jobMaster.getOwnedSlotProfiles(taskGroupLocation);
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
                if (!jobMaster.isActive()) {
                    return;
                }
                TaskDeployState deployState =
                        deploy(jobMaster.getOwnedSlotProfiles(taskGroupLocation));
                // Only the successor may resolve an in-flight deployment after retirement.
                if (jobMaster.isActive() && deployState.isPending()) {
                    awaitDeployment(currentExecutionId);
                } else if (jobMaster.isActive() && !deployState.isSuccess()) {
                    makeTaskGroupFailing(
                            new TaskGroupDeployException(deployState.getThrowableMsg()));
                }
                break;
            case FAILING:
                updateTaskState(ExecutionState.FAILED);
                break;
            case CANCELING:
                noticeTaskExecutionServiceCancel();
                break;
            case CANCELED:
                stopPhysicalVertex();
                taskFuture.complete(
                        new TaskExecutionState(
                                taskGroupLocation,
                                ExecutionState.CANCELED,
                                errorByPhysicalVertex.get()));
                return;
            case FAILED:
                stopPhysicalVertex();
                log.error(
                        String.format(
                                "%s end with state %s and Exception: %s",
                                this.taskFullName,
                                ExecutionState.FAILED,
                                errorByPhysicalVertex.get()));
                taskFuture.complete(
                        new TaskExecutionState(
                                taskGroupLocation,
                                ExecutionState.FAILED,
                                errorByPhysicalVertex.get()));
                return;
            case FINISHED:
                stopPhysicalVertex();
                taskFuture.complete(
                        new TaskExecutionState(
                                taskGroupLocation,
                                ExecutionState.FINISHED,
                                errorByPhysicalVertex.get()));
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
