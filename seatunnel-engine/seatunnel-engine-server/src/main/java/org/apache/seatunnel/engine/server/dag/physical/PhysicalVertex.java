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
import java.util.concurrent.TimeoutException;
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

    private volatile ExecutionState currExecutionState;

    public volatile boolean isRunning = false;

    /** The error throw by physicalVertex, should be set when physicalVertex throw error. */
    private AtomicReference<String> errorByPhysicalVertex = new AtomicReference<>();

    /**
     * Number of failed worker liveness checks of this vertex, used to report the first failure with
     * its stack trace and later ones without flooding the log.
     */
    private final AtomicInteger workerExecutionQueryFailures = new AtomicInteger();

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
        return Boolean.TRUE.equals(queryWorkerExecutionActive(taskGroupLocation));
    }

    /**
     * Queries whether the execution this vertex retained on its worker is still active there.
     *
     * <p>Returns {@link Boolean#FALSE} when the task group is not deployed any more or the worker
     * running it left the cluster, because a lost worker fences the execution. Returns {@code null}
     * when the answer could not be obtained: a failed RPC is not proof that user code stopped, so
     * callers that hand capacity back must keep waiting instead of treating it as terminated.
     */
    private Boolean queryWorkerExecutionActive(TaskGroupLocation taskGroupLocation) {
        return queryWorkerExecutionActive(taskGroupLocation, 0L);
    }

    /**
     * Queries the worker execution state with a bounded wait on the RPC.
     *
     * @param timeoutMillis maximum time to wait for the answer, or a non-positive value to wait
     *     without a local deadline
     */
    private Boolean queryWorkerExecutionActive(
            TaskGroupLocation taskGroupLocation, long timeoutMillis) {
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        SlotProfile slotProfile =
                getOwnedSlotProfilesByTaskGroup(taskGroupLocation, ownedSlotProfilesIMap);
        if (slotProfile == null) {
            return Boolean.FALSE;
        }
        Address worker = slotProfile.getWorker();
        List<Address> members =
                nodeEngine.getClusterService().getMembers().stream()
                        .map(Member::getAddress)
                        .collect(Collectors.toList());
        if (!members.contains(worker)) {
            log.warn(
                    "The node:{} running the taskGroup {} no longer exists, return false.",
                    worker,
                    taskGroupLocation);
            return Boolean.FALSE;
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
            if (timeoutMillis <= 0L) {
                return (Boolean) invoke.get();
            }
            return (Boolean) invoke.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            // The worker acknowledged the cancel request but did not answer this later check
            // within the remaining cancel budget. That is not proof that user code stopped, so the
            // answer stays unknown and the caller must keep waiting / keep the slot owned.
            invoke.cancel(true);
            log.error(
                    String.format(
                            "CheckTaskGroupIsExecutingOperation %s did not answer within %d ms, the worker execution state is unknown.",
                            taskGroupLocation, timeoutMillis));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error(
                    String.format(
                            "Execution of CheckTaskGroupIsExecutingOperation %s was interrupted.",
                            taskGroupLocation),
                    e);
        } catch (ExecutionException e) {
            // The wait polls every few hundred milliseconds, so only the first failure carries its
            // stack trace; the rest are counted and summarized instead of flooding the log.
            int failures = workerExecutionQueryFailures.incrementAndGet();
            if (failures == 1) {
                log.error(
                        String.format(
                                "Execution of CheckTaskGroupIsExecutingOperation %s failed, the worker execution state is unknown. ",
                                taskGroupLocation),
                        e);
            } else if (failures % 25 == 0) {
                log.warn(
                        String.format(
                                "Execution of CheckTaskGroupIsExecutingOperation %s failed %s times, the worker execution state is still unknown (last error: %s)",
                                taskGroupLocation, failures, ExceptionUtils.getMessage(e)));
            }
        }
        return null;
    }

    /**
     * Waits until the execution this vertex retained on its worker has terminated, or the worker
     * running it is gone.
     *
     * <p>A cancel request is only an acknowledgment of the request: {@code
     * TaskExecutionService#cancelTaskGroup} cancels the task futures and schedules {@code
     * Task#cancel()} asynchronously, while the task group keeps its slot until its execution
     * context leaves the worker. Handing that slot back to the pool earlier advertises capacity
     * that the previous execution can still use, so a slow or interrupt-resistant task could keep
     * writing while replacement work already runs on the "freed" slot.
     *
     * @param deadlineNanos {@link System#nanoTime()} based deadline shared by the whole cancel
     *     operation, so a wall-clock change cannot shorten or stretch the budget
     * @param pollIntervalMillis delay between two worker checks
     * @return {@code true} when the worker execution has terminated or its worker is gone, {@code
     *     false} when the deadline passed while it was still active or the wait was interrupted
     */
    public boolean awaitExecutionTerminated(long deadlineNanos, long pollIntervalMillis) {
        while (true) {
            long remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMillis <= 0) {
                log.warn(
                        "{} did not confirm termination on the worker before the cancel deadline, its slot must not be reused.",
                        taskFullName);
                return false;
            }
            if (Boolean.FALSE.equals(
                    queryWorkerExecutionActive(taskGroupLocation, remainingMillis))) {
                return true;
            }
            remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMillis <= 0) {
                log.warn(
                        "{} did not confirm termination on the worker before the cancel deadline, its slot must not be reused.",
                        taskFullName);
                return false;
            }
            try {
                Thread.sleep(Math.min(pollIntervalMillis, remainingMillis));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn(
                        "{} was interrupted while waiting for the worker execution to terminate.",
                        taskFullName);
                return false;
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
                    return server.getSlotService()
                            .getSlotContext(slotProfile)
                            .getTaskExecutionService()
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

    private TaskDeployState deployInternal(
            Function<TaskGroupImmutableInformation, TaskDeployState> taskGroupConsumer) {
        TaskGroupImmutableInformation taskGroupImmutableInformation =
                getTaskGroupImmutableInformation();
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
        List<Data> tasksData =
                this.taskGroup.getTasks().stream()
                        .map(task -> (Data) nodeEngine.getSerializationService().toData(task))
                        .collect(Collectors.toList());
        return new TaskGroupImmutableInformation(
                this.taskGroup.getTaskGroupLocation().getJobId(),
                flakeIdGenerator.newId(),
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

            // now do the actual state transition
            RetryUtils.retryWithException(
                    () -> {
                        updateStateTimestamps(targetState);
                        if (runningJobStateIMap.get(taskGroupLocation) != null) {
                            runningJobStateIMap.set(taskGroupLocation, targetState);
                        }
                        return null;
                    },
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            ExceptionUtil::isOperationNeedRetryException,
                            Constant.OPERATION_RETRY_SLEEP));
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
        Boolean workerExecutionActive = queryWorkerExecutionActive(taskGroupLocation);
        if (isExplicitlyNotExecuting(workerExecutionActive)) {
            // Only an explicit "the task group is not executing" answer allows the vertex to be
            // published as CANCELED without asking the worker to stop. A null answer means the
            // liveness check itself failed or was interrupted, which is not proof that user code
            // stopped: sending the cancel anyway is the only way to make sure the retained
            // execution ends, and cancelling an already finished task group is a no-op.
            updateTaskState(ExecutionState.CANCELED);
            return;
        }
        if (sendCancelToWorker()) {
            // A live member accepted the cancel request, so the terminal callback of the retained
            // execution is what ends this vertex. Publishing CANCELED here would let the pipeline
            // restore while the previous execution still runs, and its late terminal callback
            // would then cancel the freshly restored task group.
            return;
        }
        if (!taskFuture.isDone() && ExecutionState.CANCELING.equals(getExecutionState())) {
            log.warn(
                    "{} cancel did not receive a terminal callback before member {} became unavailable, mark task as CANCELED locally.",
                    taskFullName,
                    getCurrentExecutionAddress());
            updateTaskState(ExecutionState.CANCELED);
        }
    }

    /**
     * Whether the worker explicitly reported that the retained task group is not executing.
     *
     * <p>An unknown answer is not a negative one: a failed, interrupted or timed-out liveness check
     * must not be read as "user code stopped", because that would publish CANCELED locally while
     * the task keeps running and its slot stays owned.
     */
    @VisibleForTesting
    static boolean isExplicitlyNotExecuting(Boolean workerExecutionActive) {
        return Boolean.FALSE.equals(workerExecutionActive);
    }

    /**
     * Asks the worker that runs the retained task group to cancel it.
     *
     * <p>The request is retried until the worker accepts it, the task group reports a terminal
     * state through its callback, or the worker leaves the cluster; the ownership of the slot is
     * kept until one of those happens. A caller that already published a terminal state locally can
     * use this to re-send the cancel of a still running execution.
     *
     * @return {@code true} when a live cluster member accepted the cancel request, so the terminal
     *     callback of that execution is still expected; {@code false} when the request could not be
     *     delivered any more because the execution is already done, has no execution address or its
     *     worker left the cluster
     */
    private boolean sendCancelToWorker() {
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
                return true;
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
        return false;
    }

    /**
     * Re-sends the cancel request of a worker execution this vertex still retains, without changing
     * the local vertex state.
     *
     * <p>{@link #forceStop()} publishes {@code CANCELED} on the vertex during the first attempt, so
     * it returns early on every later attempt. A cancellation that could not confirm termination
     * therefore has to send the cancel again itself; otherwise a worker whose first liveness probe
     * failed would keep running while the job stayed {@code CANCELING} and kept owning its slots.
     */
    public void renewCancelRequest() {
        if (taskFuture.isDone() || getCurrentExecutionAddress() == null) {
            return;
        }
        sendCancelToWorker();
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
            log.info(String.format("%s turn to state %s.", taskFullName, ExecutionState.CREATED));
        }
    }

    public void reset() {
        resetExecutionState();
    }

    public String getTaskFullName() {
        return taskFullName;
    }

    public void updateStateByExecutionService(TaskExecutionState taskExecutionState) {
        if (!taskExecutionState.getExecutionState().isEndState()) {
            throw new SeaTunnelEngineException(
                    String.format(
                            "The state must be end state from ExecutionService, can not be %s",
                            taskExecutionState.getExecutionState()));
        }
        errorByPhysicalVertex.compareAndSet(null, taskExecutionState.getThrowableMsg());
        updateTaskState(taskExecutionState.getExecutionState());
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
