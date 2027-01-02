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
import org.apache.seatunnel.engine.server.metrics.archive.ExecutionReceiptEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.ExecutionReceiptRecord;
import org.apache.seatunnel.engine.server.metrics.archive.GroupStateRecord;
import org.apache.seatunnel.engine.server.metrics.archive.MetricsArchiveCoordinator;
import org.apache.seatunnel.engine.server.metrics.archive.PipelineWorkRecord;
import org.apache.seatunnel.engine.server.metrics.archive.RunArchiveEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.TaskStatusAckResponse;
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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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

    /** Default non-renewable receipt creation deadline window (D) from dispatch time. */
    public static final long DEFAULT_RECEIPT_INIT_WINDOW_MS = TimeUnit.MINUTES.toMillis(5);

    private volatile ExecutionState currExecutionState;

    public volatile boolean isRunning = false;

    /** The error throw by physicalVertex, should be set when physicalVertex throw error. */
    private AtomicReference<String> errorByPhysicalVertex = new AtomicReference<>();

    private volatile String jobRunId;

    private final AtomicInteger attemptSeqGenerator = new AtomicInteger(0);

    private volatile int currentAttemptSeq;

    private volatile Long currentExecutionId;

    private volatile String currentMemberUuid;

    private volatile long currentInitDeadlineMs;

    private volatile int lastRevokedAttemptSeq;

    private volatile Long lastRevokedExecutionId;

    private volatile boolean identityRestored;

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

        this.currExecutionState = (ExecutionState) runningJobStateIMap.get(taskGroupLocation);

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
    }

    public PassiveCompletableFuture<TaskExecutionState> initStateFuture() {
        this.taskFuture = new CompletableFuture<>();
        this.currExecutionState = (ExecutionState) runningJobStateIMap.get(taskGroupLocation);
        if (currExecutionState != null) {
            log.info(
                    String.format(
                            "The task %s is in state %s when init state future",
                            taskFullName, currExecutionState));
        }
        // if the task state is RUNNING
        // We need to check the real running status of Task from taskExecutionServer.
        // Because the state may be RUNNING when the cluster is restarted, but the Task no longer
        // exists.
        if (ExecutionState.RUNNING.equals(currExecutionState)) {
            if (!checkTaskGroupIsExecuting(taskGroupLocation)) {
                updateTaskState(ExecutionState.FAILING);
            }
        } else if (ExecutionState.DEPLOYING.equals(currExecutionState)) {
            if (!checkTaskGroupIsExecuting(taskGroupLocation)) {
                updateTaskState(ExecutionState.FAILING);
            }
        }
        return new PassiveCompletableFuture<>(this.taskFuture);
    }

    public void restoreExecutionState() {
        startPhysicalVertex();
        stateProcess();
    }

    private boolean checkTaskGroupIsExecuting(TaskGroupLocation taskGroupLocation) {
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        SlotProfile slotProfile =
                getOwnedSlotProfilesByTaskGroup(taskGroupLocation, ownedSlotProfilesIMap);
        if (null != slotProfile) {
            Address worker = slotProfile.getWorker();
            List<Address> members =
                    nodeEngine.getClusterService().getMembers().stream()
                            .map(Member::getAddress)
                            .collect(Collectors.toList());
            if (!members.contains(worker)) {
                log.warn(
                        "The node:{} running the taskGroup {} no longer exists, return false.",
                        worker.toString(),
                        taskGroupLocation);
                return false;
            }
            InvocationFuture<Object> invoke =
                    nodeEngine
                            .getOperationService()
                            .createInvocationBuilder(
                                    SeaTunnelServer.SERVICE_NAME,
                                    new CheckTaskGroupIsExecutingOperation(taskGroupLocation),
                                    worker)
                            .invoke();
            try {
                return (Boolean) invoke.get();
            } catch (InterruptedException | ExecutionException e) {
                log.error(
                        String.format(
                                "Execution of CheckTaskGroupIsExecutingOperation %s failed, checkTaskGroupIsExecuting return false. ",
                                taskGroupLocation),
                        e);
            }
        }
        return false;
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
                slotProfile,
                taskGroupImmutableInformation -> {
                    SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
                    return server.getSlotService()
                            .getSlotContext(slotProfile)
                            .getTaskExecutionService()
                            .deployTask(
                                    taskGroupImmutableInformation,
                                    () -> server.getSlotService().getSlotContext(slotProfile));
                });
    }

    private TaskDeployState deployOnRemote(@NonNull SlotProfile slotProfile) {
        return deployInternal(
                slotProfile,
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

    /**
     * Executes the full deployment preparation, archive pre-creation/handover, consumer callback,
     * and state transition sequence; exposed for deterministic unit tests without mocking private
     * methods.
     *
     * @param slotProfile target slot profile, or {@code null} when member UUID is omitted in tests
     * @param taskGroupConsumer deploy transport callback receiving the constructed immutable info
     * @return deployment state outcome
     */
    @VisibleForTesting
    public TaskDeployState deployWithConsumer(
            SlotProfile slotProfile,
            Function<TaskGroupImmutableInformation, TaskDeployState> taskGroupConsumer) {
        return deployInternal(slotProfile, taskGroupConsumer);
    }

    private TaskDeployState deployInternal(
            SlotProfile slotProfile,
            Function<TaskGroupImmutableInformation, TaskDeployState> taskGroupConsumer) {
        if (!identityRestored
                && getEffectiveJobRunId() != null
                && resolveMetricsArchiveCoordinator() != null
                && !restoreExecutionIdentityFromArchive()) {
            return TaskDeployState.failed(
                    new TaskGroupDeployException(
                            "Execution identity is pending recovery for " + taskFullName));
        }
        String targetMemberUuid = resolveMemberUuid(slotProfile);
        // A real assignment requires an exact cleanup target before issuing an authorization.
        if (slotProfile != null && targetMemberUuid == null && getEffectiveJobRunId() != null) {
            return TaskDeployState.failed(
                    new TaskGroupDeployException(
                            "Assigned worker left before deployment of " + taskFullName));
        }
        TaskGroupImmutableInformation taskGroupImmutableInformation =
                createTaskGroupImmutableInformation(targetMemberUuid);
        TaskDeployState preCreateFailure =
                preCreateExecutionReceiptIfEnabled(taskGroupImmutableInformation);
        if (preCreateFailure != null) {
            return finishDeployment(preCreateFailure);
        }
        TaskDeployState state = taskGroupConsumer.apply(taskGroupImmutableInformation);
        return finishDeployment(state);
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
        return createTaskGroupImmutableInformation(null);
    }

    private TaskGroupImmutableInformation createTaskGroupImmutableInformation(
            String targetMemberUuid) {
        List<Data> tasksData =
                this.taskGroup.getTasks().stream()
                        .map(task -> (Data) nodeEngine.getSerializationService().toData(task))
                        .collect(Collectors.toList());
        String effectiveRunId = getEffectiveJobRunId();
        int attemptSeq = attemptSeqGenerator.incrementAndGet();
        long executionId = flakeIdGenerator.newId();
        long nowMs = System.currentTimeMillis();
        long initDeadlineMs = nowMs + DEFAULT_RECEIPT_INIT_WINDOW_MS;
        this.currentAttemptSeq = attemptSeq;
        this.currentExecutionId = executionId;
        this.currentMemberUuid = targetMemberUuid;
        this.currentInitDeadlineMs = initDeadlineMs;
        return new TaskGroupImmutableInformation(
                this.taskGroup.getTaskGroupLocation().getJobId(),
                executionId,
                this.taskGroup.getTaskGroupType(),
                this.taskGroup.getTaskGroupLocation(),
                this.taskGroup.getTaskGroupName(),
                tasksData,
                this.pluginJarsUrls,
                this.connectorJarIdentifiers,
                effectiveRunId,
                attemptSeq,
                targetMemberUuid,
                initDeadlineMs);
    }

    private String resolveMemberUuid(SlotProfile slotProfile) {
        if (slotProfile == null
                || slotProfile.getWorker() == null
                || nodeEngine == null
                || nodeEngine.getClusterService() == null) {
            return null;
        }
        Member member = nodeEngine.getClusterService().getMember(slotProfile.getWorker());
        return member != null && member.getUuid() != null ? member.getUuid().toString() : null;
    }

    private TaskDeployState preCreateExecutionReceiptIfEnabled(TaskGroupImmutableInformation info) {
        if (info.getJobRunId() == null
                || info.getAttemptSeq() <= 0
                || nodeEngine == null
                || nodeEngine.getHazelcastInstance() == null) {

            this.identityRestored = true;
            return null;
        }
        MetricsArchiveCoordinator archiveCoordinator = resolveMetricsArchiveCoordinator();
        if (archiveCoordinator != null) {
            int pipelineId = info.getTaskGroupLocation().getPipelineId();
            Set<TaskGroupLocation> expectedGroups = resolvePipelineExpectedGroups(pipelineId);
            boolean savepointRequired =
                    jobMaster != null
                            && jobMaster.getCheckpointManager() != null
                            && jobMaster
                                    .getCheckpointManager()
                                    .isPipelineSavePointEnd(
                                            info.getTaskGroupLocation().getPipelineLocation());
            RunArchiveEntryProcessor.Outcome authOutcome =
                    archiveCoordinator.authorizePipelineDispatch(
                            info.getJobRunId(),
                            info.getJobId(),
                            pipelineId,
                            1L,
                            expectedGroups,
                            savepointRequired);
            if (authOutcome == RunArchiveEntryProcessor.Outcome.ABSENT && jobMaster != null) {
                jobMaster.ensureRunArchiveManifestRegistered();
                authOutcome =
                        archiveCoordinator.authorizePipelineDispatch(
                                info.getJobRunId(),
                                info.getJobId(),
                                pipelineId,
                                1L,
                                expectedGroups,
                                savepointRequired);
            }
            if (authOutcome != RunArchiveEntryProcessor.Outcome.APPLIED
                    && authOutcome != RunArchiveEntryProcessor.Outcome.ALREADY_APPLIED) {
                String msg =
                        String.format(
                                "Rejecting dispatch for %s because run %s authorization returned %s",
                                info.getTaskGroupLocation(), info.getJobRunId(), authOutcome);
                log.warn(msg);
                return TaskDeployState.failed(new TaskGroupDeployException(msg));
            }
            GroupStateRecord recordedGroup =
                    archiveCoordinator.getGroupState(
                            info.getJobRunId(), info.getTaskGroupLocation());
            if (recordedGroup != null
                    && recordedGroup.getPhase() == GroupStateRecord.Phase.REPLACING) {
                recordedGroup =
                        archiveCoordinator.resumeReplacingGroup(
                                info.getJobRunId(), info.getTaskGroupLocation(), recordedGroup);
                if (recordedGroup == null
                        || recordedGroup.getPhase() == GroupStateRecord.Phase.REPLACING) {
                    return TaskDeployState.failed(
                            new TaskGroupDeployException(
                                    "Previous task-group handover is still pending for "
                                            + taskFullName));
                }
            }
            boolean prepared;
            if (recordedGroup != null
                    && recordedGroup.getPhase() == GroupStateRecord.Phase.ACTIVE
                    && info.getAttemptSeq() > recordedGroup.getCurrentAttemptSeq()) {
                prepared =
                        archiveCoordinator.replaceGroupExecutionWithHandover(
                                info.getJobRunId(),
                                pipelineId,
                                info.getTaskGroupLocation(),
                                info.getAttemptSeq(),
                                recordedGroup.getCurrentAttemptSeq(),
                                recordedGroup.getCurrentExecutionId(),
                                info.getAttemptSeq(),
                                info.getExecutionId(),
                                info.getTargetMemberUuid(),
                                info.getInitDeadlineMs(),
                                0L);
            } else {
                PipelineWorkRecord existingWork =
                        archiveCoordinator.getPipelineWork(info.getJobRunId(), pipelineId);
                if (recordedGroup == null
                        && existingWork != null
                        && existingWork.getMaxAttemptSeq(info.getTaskGroupLocation()) > 0
                        && !archiveCoordinator.canReauthorizeEmptyGroupAfterInitTimeout(
                                info.getJobRunId(),
                                pipelineId,
                                info.getTaskGroupLocation(),
                                nodeEngine.getClusterService().getClusterTime(),
                                jobMaster
                                        .getSeaTunnelServer()
                                        .getCoordinatorService()
                                        .isArchiveClockAndPartitionsTrusted())) {
                    String msg =
                            String.format(
                                    "Empty-group re-authorization guard rejected %s (runId=%s, attemptSeq=%d)",
                                    info.getTaskGroupLocation(),
                                    info.getJobRunId(),
                                    info.getAttemptSeq());
                    log.warn(msg);
                    return TaskDeployState.failed(new TaskGroupDeployException(msg));
                }
                prepared =
                        archiveCoordinator.authorizeAndPrepareAttempt(
                                info.getJobRunId(),
                                pipelineId,
                                info.getTaskGroupLocation(),
                                info.getAttemptSeq(),
                                info.getAttemptSeq(),
                                info.getExecutionId(),
                                info.getTargetMemberUuid(),
                                info.getInitDeadlineMs(),
                                0L,
                                true,
                                recordedGroup == null ? existingWork : null);
            }
            if (prepared) {

                this.identityRestored = true;
                return null;
            }
            String msg =
                    String.format(
                            "Failed to authorize/prepare archive attempt for %s (runId=%s, attemptSeq=%d, executionId=%d)",
                            info.getTaskGroupLocation(),
                            info.getJobRunId(),
                            info.getAttemptSeq(),
                            info.getExecutionId());
            log.error(msg);
            return TaskDeployState.failed(new TaskGroupDeployException(msg));
        }
        IMap<Object, Object> groupStateMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_METRICS_GROUP_STATE);
        if (groupStateMap == null) {
            return null;
        }
        ExecutionReceiptRecord.Key receiptKey =
                new ExecutionReceiptRecord.Key(
                        info.getJobRunId(), info.getTaskGroupLocation(), info.getAttemptSeq());
        ExecutionReceiptEntryProcessor.InitResult result =
                (ExecutionReceiptEntryProcessor.InitResult)
                        groupStateMap.executeOnKey(
                                receiptKey,
                                ExecutionReceiptEntryProcessor.init(
                                        info.getExecutionId(),
                                        info.getTargetMemberUuid(),
                                        info.getInitDeadlineMs(),
                                        0L));
        if (result == ExecutionReceiptEntryProcessor.InitResult.CREATED
                || result == ExecutionReceiptEntryProcessor.InitResult.ALREADY_EXISTS) {

            this.identityRestored = true;
            return null;
        }
        String message =
                String.format(
                        "Failed to pre-create execution receipt for %s (runId=%s, attemptSeq=%d, executionId=%d): %s",
                        info.getTaskGroupLocation(),
                        info.getJobRunId(),
                        info.getAttemptSeq(),
                        info.getExecutionId(),
                        result);
        log.error(message);
        return TaskDeployState.failed(new TaskGroupDeployException(message));
    }

    private MetricsArchiveCoordinator resolveMetricsArchiveCoordinator() {
        if (jobMaster == null
                || jobMaster.getSeaTunnelServer() == null
                || jobMaster.getSeaTunnelServer().getCoordinatorService() == null) {
            return null;
        }
        return jobMaster
                .getSeaTunnelServer()
                .getCoordinatorService()
                .getMetricsArchiveCoordinator();
    }

    private Set<TaskGroupLocation> resolvePipelineExpectedGroups(int pipelineId) {
        Set<TaskGroupLocation> groups = new LinkedHashSet<>();
        if (jobMaster != null && jobMaster.getPhysicalPlan() != null) {
            for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
                if (subPlan.getPipelineLocation().getPipelineId() == pipelineId) {
                    subPlan.getCoordinatorVertexList()
                            .forEach(v -> groups.add(v.getTaskGroupLocation()));
                    subPlan.getPhysicalVertexList()
                            .forEach(v -> groups.add(v.getTaskGroupLocation()));
                    break;
                }
            }
        }
        if (groups.isEmpty()) {
            groups.add(this.taskGroupLocation);
        }
        return groups;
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
        tryUpdateTaskState(targetState);
    }

    /**
     * Attempts to persist and apply a state transition, returning {@code true} only when the state
     * actually transitioned in {@code runningJobStateIMap}.
     */
    synchronized boolean tryUpdateTaskState(@NonNull ExecutionState targetState) {
        try {
            ExecutionState current = (ExecutionState) runningJobStateIMap.get(taskGroupLocation);
            if (current == null) {
                log.warn(
                        "{} current state is null, skip transition to {}. Task execution location: {}",
                        taskFullName,
                        targetState,
                        taskGroupLocation);
                return false;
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
                return false;
            }

            // consistency check
            if (current.isEndState()) {
                String message = "Task is trying to leave terminal state " + current;
                log.error(message);
                return false;
            }

            // now do the actual state transition
            boolean persisted =
                    RetryUtils.retryWithException(
                            () -> {
                                updateStateTimestamps(targetState);
                                if (runningJobStateIMap.get(taskGroupLocation) != null) {
                                    runningJobStateIMap.set(taskGroupLocation, targetState);
                                    return Boolean.TRUE;
                                }
                                return Boolean.FALSE;
                            },
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    ExceptionUtil::isOperationNeedRetryException,
                                    Constant.OPERATION_RETRY_SLEEP));
            if (!persisted) {
                return false;
            }
            this.currExecutionState = targetState;
            log.info(
                    String.format(
                            "%s turned from state %s to %s.", taskFullName, current, targetState));
            stateProcess();
            return true;
        } catch (Exception e) {
            log.error(ExceptionUtils.getMessage(e));
            if (!targetState.equals(ExecutionState.FAILING)) {
                makeTaskGroupFailing(e);
            }
            return false;
        }
    }

    /**
     * Requests cancellation and publishes any terminal result received while state processing was
     * stopped for pipeline restore.
     */
    public synchronized void cancel() {
        if (!getExecutionState().isEndState()) {
            updateTaskState(ExecutionState.CANCELING);
        } else if (!taskFuture.isDone()) {
            // A late terminal callback may arrive before this vertex resumes. Its new completion
            // future still needs to be resolved without changing the terminal state.
            stateProcess();
        }
    }

    private void noticeTaskExecutionServiceCancel() {
        // Check whether the node exists, and whether the Task on the node exists. If there is no
        // direct update state
        if (!checkTaskGroupIsExecuting(taskGroupLocation)) {
            updateTaskState(ExecutionState.CANCELED);
            return;
        }
        int i = 0;
        // In order not to generate uncontrolled tasks, We will try again until the taskFuture is
        // completed
        Address executionAddress = getCurrentExecutionAddress();
        while (!taskFuture.isDone()
                && executionAddress != null
                && nodeEngine.getClusterService().getMember(executionAddress) != null) {
            try {
                i++;
                log.info(
                        String.format(
                                "Send cancel %s operator to member %s",
                                taskFullName, executionAddress));
                nodeEngine
                        .getOperationService()
                        .createInvocationBuilder(
                                Constant.SEATUNNEL_SERVICE_NAME,
                                new CancelTaskOperation(taskGroupLocation),
                                executionAddress)
                        .invoke()
                        .get();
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
            executionAddress = getCurrentExecutionAddress();
        }

        if (!taskFuture.isDone() && ExecutionState.CANCELING.equals(getExecutionState())) {
            log.warn(
                    "{} cancel did not receive a terminal callback before member {} became unavailable, mark task as CANCELED locally.",
                    taskFullName,
                    executionAddress);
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
            this.currExecutionState = ExecutionState.CREATED;
            if (this.currentAttemptSeq > 0 && this.currentExecutionId != null) {
                if (this.currentAttemptSeq >= this.lastRevokedAttemptSeq) {
                    this.lastRevokedAttemptSeq = this.currentAttemptSeq;
                    this.lastRevokedExecutionId = this.currentExecutionId;
                }
            }
            this.currentExecutionId = null;
            this.currentMemberUuid = null;
            this.currentInitDeadlineMs = 0L;

            this.identityRestored = true;
            log.info(String.format("%s turn to state %s.", taskFullName, ExecutionState.CREATED));
        }
    }

    /**
     * Rebuilds durable execution identity and monotonic attempt sequence from {@code Group} and
     * {@code Work} after active-master failover so stale notifications cannot corrupt the running
     * attempt or release its slot, and subsequent redeployments advance strictly past prior seqs.
     */
    public synchronized boolean restoreExecutionIdentityFromArchive() {
        String effectiveRunId = getEffectiveJobRunId();
        if (effectiveRunId == null) {
            return false;
        }
        MetricsArchiveCoordinator archiveCoordinator = resolveMetricsArchiveCoordinator();
        if (archiveCoordinator == null) {
            return false;
        }
        try {
            GroupStateRecord group =
                    archiveCoordinator.getGroupState(effectiveRunId, taskGroupLocation);
            if (group != null && group.getPhase() == GroupStateRecord.Phase.REPLACING) {
                group =
                        archiveCoordinator.resumeReplacingGroup(
                                effectiveRunId, taskGroupLocation, group);
                if (group == null || group.getPhase() == GroupStateRecord.Phase.REPLACING) {
                    return false;
                }
            }
            PipelineWorkRecord work =
                    archiveCoordinator.getPipelineWork(
                            effectiveRunId, taskGroupLocation.getPipelineId());
            int maxKnownSeq = 0;
            if (work != null) {
                maxKnownSeq = work.getMaxAttemptSeq(taskGroupLocation);
                // A previous master may still create the first Group. Keep takeover in the
                // preparation queue until that Group appears or the original grant expires.
                if (group == null
                        && maxKnownSeq > 0
                        && !work.isCreateEligibilityClosed()
                        && !archiveCoordinator.canReauthorizeEmptyGroupAfterInitTimeout(
                                effectiveRunId,
                                taskGroupLocation.getPipelineId(),
                                taskGroupLocation,
                                nodeEngine.getClusterService().getClusterTime(),
                                jobMaster
                                        .getSeaTunnelServer()
                                        .getCoordinatorService()
                                        .isArchiveClockAndPartitionsTrusted())) {
                    return false;
                }
            }
            if (group != null) {
                maxKnownSeq = Math.max(maxKnownSeq, group.getCurrentAttemptSeq());
                if (group.getPhase() == GroupStateRecord.Phase.ACTIVE) {
                    this.currentAttemptSeq = group.getCurrentAttemptSeq();
                    this.currentExecutionId = group.getCurrentExecutionId();
                    this.currentMemberUuid = group.getTargetMemberUuid();
                    this.currentInitDeadlineMs = group.getCreateDeadlineMs();

                    if (group.getLastHandedOverAttemptSeq() > 0) {
                        this.lastRevokedAttemptSeq =
                                Math.max(
                                        this.lastRevokedAttemptSeq,
                                        group.getLastHandedOverAttemptSeq());
                    }
                } else if (group.getPhase() == GroupStateRecord.Phase.CLOSED_TOMBSTONE) {
                    this.lastRevokedAttemptSeq = Math.max(this.lastRevokedAttemptSeq, maxKnownSeq);
                }
            }
            if (maxKnownSeq > 0) {
                int targetSeq = maxKnownSeq;
                this.attemptSeqGenerator.accumulateAndGet(targetSeq, Math::max);
            }
            this.identityRestored = true;
            return true;
        } catch (Exception e) {
            log.warn(
                    "Failed to restore execution identity from archive for {} (runId={}): {}",
                    taskFullName,
                    effectiveRunId,
                    ExceptionUtils.getMessage(e));
            return false;
        }
    }

    public void reset() {
        resetExecutionState();
    }

    public String getTaskFullName() {
        return taskFullName;
    }

    public void updateStateByExecutionService(TaskExecutionState taskExecutionState) {
        applyTerminalStateFromExecutionService(taskExecutionState);
    }

    /**
     * Applies a terminal execution state reported by a worker only when its run and execution
     * identity matches the active attempt and the state transition actually commits.
     *
     * @param taskExecutionState terminal state notification from worker or coordinator failover
     * @return state-channel acknowledgement
     */
    public synchronized TaskStatusAckResponse.StateAck applyTerminalStateFromExecutionService(
            TaskExecutionState taskExecutionState) {
        if (!taskExecutionState.getExecutionState().isEndState()) {
            throw new SeaTunnelEngineException(
                    String.format(
                            "The state must be end state from ExecutionService, can not be %s",
                            taskExecutionState.getExecutionState()));
        }
        String effectiveRunId = getEffectiveJobRunId();
        if (effectiveRunId != null
                && taskExecutionState.getJobRunId() != null
                && !effectiveRunId.equals(taskExecutionState.getJobRunId())) {
            log.info(
                    "Ignore stale terminal state for {} from runId {} (active runId={})",
                    taskFullName,
                    taskExecutionState.getJobRunId(),
                    effectiveRunId);
            return TaskStatusAckResponse.StateAck.STALE_EXECUTION;
        }
        if (this.lastRevokedExecutionId != null
                && taskExecutionState.getExecutionId() != null
                && this.lastRevokedExecutionId.equals(taskExecutionState.getExecutionId())) {
            log.info(
                    "Ignore revoked executionId {} for {}",
                    taskExecutionState.getExecutionId(),
                    taskFullName);
            return TaskStatusAckResponse.StateAck.STALE_EXECUTION;
        }
        if (this.lastRevokedAttemptSeq > 0
                && taskExecutionState.getAttemptSeq() > 0
                && taskExecutionState.getAttemptSeq() <= this.lastRevokedAttemptSeq) {
            log.info(
                    "Ignore revoked attemptSeq {} (revoked<={}) for {}",
                    taskExecutionState.getAttemptSeq(),
                    this.lastRevokedAttemptSeq,
                    taskFullName);
            return TaskStatusAckResponse.StateAck.STALE_EXECUTION;
        }
        if (effectiveRunId != null
                && !this.identityRestored
                && this.currentExecutionId == null
                && this.attemptSeqGenerator.get() == 0
                && (taskExecutionState.getExecutionId() != null
                        || taskExecutionState.getAttemptSeq() > 0)) {
            restoreExecutionIdentityFromArchive();
            if (!this.identityRestored && this.currentExecutionId == null) {
                return TaskStatusAckResponse.StateAck.RETRY_LATER;
            }
        }
        if (this.currentExecutionId == null
                && ExecutionState.CREATED.equals(this.currExecutionState)
                && (taskExecutionState.getExecutionId() != null
                        || taskExecutionState.getAttemptSeq() > 0)) {
            log.info(
                    "Ignore terminal state for {} while vertex is reset awaiting next deploy (attemptSeq={}, executionId={})",
                    taskFullName,
                    taskExecutionState.getAttemptSeq(),
                    taskExecutionState.getExecutionId());
            return TaskStatusAckResponse.StateAck.STALE_EXECUTION;
        }
        Long activeExecutionId = this.currentExecutionId;
        if (activeExecutionId != null
                && taskExecutionState.getExecutionId() != null
                && !activeExecutionId.equals(taskExecutionState.getExecutionId())) {
            log.info(
                    "Ignore stale terminal state for {} from executionId {} (active executionId={})",
                    taskFullName,
                    taskExecutionState.getExecutionId(),
                    activeExecutionId);
            return TaskStatusAckResponse.StateAck.STALE_EXECUTION;
        }
        int activeAttemptSeq = this.currentAttemptSeq;
        if (activeAttemptSeq > 0
                && taskExecutionState.getAttemptSeq() > 0
                && activeAttemptSeq != taskExecutionState.getAttemptSeq()) {
            log.info(
                    "Ignore stale terminal state for {} from attemptSeq {} (active attemptSeq={})",
                    taskFullName,
                    taskExecutionState.getAttemptSeq(),
                    activeAttemptSeq);
            return TaskStatusAckResponse.StateAck.STALE_EXECUTION;
        }
        if (currExecutionState != null && currExecutionState.isEndState()) {
            return TaskStatusAckResponse.StateAck.ALREADY_APPLIED;
        }
        errorByPhysicalVertex.compareAndSet(null, taskExecutionState.getThrowableMsg());
        boolean transitioned = tryUpdateTaskState(taskExecutionState.getExecutionState());
        if (transitioned) {
            return TaskStatusAckResponse.StateAck.APPLIED;
        }
        if (currExecutionState != null && currExecutionState.isEndState()) {
            return TaskStatusAckResponse.StateAck.ALREADY_APPLIED;
        }
        return TaskStatusAckResponse.StateAck.RETRY_LATER;
    }

    /**
     * Binds an explicit job run identifier to this vertex (also inherited from {@link JobMaster}).
     *
     * @param jobRunId owning job run identifier
     */
    public void setJobRunId(String jobRunId) {
        this.jobRunId = jobRunId;
    }

    /**
     * Returns the effective job run identifier for this vertex.
     *
     * @return job run identifier, or {@code null} when running under legacy/test setup without one
     */
    public String getEffectiveJobRunId() {
        if (this.jobRunId != null) {
            return this.jobRunId;
        }
        return this.jobMaster != null ? this.jobMaster.getJobRunId() : null;
    }

    public int getCurrentAttemptSeq() {
        return currentAttemptSeq;
    }

    public Long getCurrentExecutionId() {
        return currentExecutionId;
    }

    public String getCurrentMemberUuid() {
        return currentMemberUuid;
    }

    public long getCurrentInitDeadlineMs() {
        return currentInitDeadlineMs;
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
                TaskDeployState deployState =
                        deploy(jobMaster.getOwnedSlotProfiles(taskGroupLocation));
                if (!deployState.isSuccess()) {
                    makeTaskGroupFailing(
                            new TaskGroupDeployException(deployState.getThrowableMsg()));
                } else {
                    updateTaskState(ExecutionState.RUNNING);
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
