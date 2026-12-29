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

package org.apache.seatunnel.engine.server.task;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.event.EnumeratorCloseEvent;
import org.apache.seatunnel.api.source.event.EnumeratorOpenEvent;
import org.apache.seatunnel.api.source.scheduler.CoordinatorScheduler;
import org.apache.seatunnel.engine.common.config.server.ManagedSourceRuntimeConfig;
import org.apache.seatunnel.engine.common.runtime.source.ManagedSourceRuntimeSelection;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.event.JobEventListener;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.context.SeaTunnelSplitEnumeratorContext;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.BarrierFlowOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.task.source.ManagedCoordinatorCheckpointState;
import org.apache.seatunnel.engine.server.task.source.ManagedCoordinatorCheckpointStateSerializer;
import org.apache.seatunnel.engine.server.task.source.ManagedSourceCoordinatorRuntime;
import org.apache.seatunnel.engine.server.task.source.ManagedSourceRegistration;
import org.apache.seatunnel.engine.server.task.source.SourceCommandAdmissionAck;
import org.apache.seatunnel.engine.server.task.source.SourceCommandAdmissionStatus;
import org.apache.seatunnel.engine.server.task.source.SourceCommandEnvelope;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.Serializable;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import static org.apache.seatunnel.engine.common.utils.ExceptionUtil.sneaky;
import static org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState.CANCELED;
import static org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState.CLOSED;
import static org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState.PREPARE_CLOSE;
import static org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState.READY_START;
import static org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState.RUNNING;
import static org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState.STARTING;
import static org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState.WAITING_RESTORE;

@Slf4j
public class SourceSplitEnumeratorTask<SplitT extends SourceSplit> extends CoordinatorTask {

    private static final long serialVersionUID = -3713701594297977775L;

    private final SourceAction<?, SplitT, Serializable> source;
    private final ManagedSourceRuntimeSelection runtimeSelection;
    private SourceSplitEnumerator<SplitT, Serializable> enumerator;
    private SeaTunnelSplitEnumeratorContext<SplitT> enumeratorContext;

    private Serializer<Serializable> enumeratorStateSerializer;
    private volatile Serializer<SplitT> splitSerializer;

    private int maxReaderSize;
    private Set<Long> unfinishedReaders;
    private Map<TaskLocation, Address> taskMemberMapping;
    private Map<Long, TaskLocation> taskIDToTaskLocationMapping;
    private Map<Integer, TaskLocation> taskIndexToTaskLocationMapping;

    private volatile SeaTunnelTaskState currState;

    private volatile boolean readerRegisterComplete;

    private volatile boolean prepareCloseTriggered;

    private transient ManagedSourceCoordinatorRuntime<SplitT> managedCoordinatorRuntime;
    private transient ManagedSourceRuntimeConfig managedSourceRuntimeConfig;

    @Override
    public void init() throws Exception {
        currState = SeaTunnelTaskState.INIT;
        super.init();
        readerRegisterComplete = false;
        log.info(
                "starting seatunnel source split enumerator task, source name: "
                        + source.getName());
        enumeratorStateSerializer = this.source.getSource().getEnumeratorStateSerializer();
        splitSerializer = this.source.getSource().getSplitSerializer();
        taskMemberMapping = new ConcurrentHashMap<>();
        taskIDToTaskLocationMapping = new ConcurrentHashMap<>();
        taskIndexToTaskLocationMapping = new ConcurrentHashMap<>();
        maxReaderSize = source.getParallelism();
        unfinishedReaders = new CopyOnWriteArraySet<>();
        managedSourceRuntimeConfig =
                getExecutionContext()
                        .getTaskExecutionService()
                        .getSeaTunnelConfig()
                        .getEngineConfig()
                        .getManagedSourceRuntimeConfig();
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime =
                    new ManagedSourceCoordinatorRuntime<>(
                            this,
                            splitSerializer,
                            enumeratorStateSerializer,
                            managedSourceRuntimeConfig,
                            runtimeSelection,
                            Thread.currentThread().getContextClassLoader());
        }
        enumeratorContext =
                new SeaTunnelSplitEnumeratorContext<>(
                        this.source.getParallelism(),
                        this,
                        getMetricsContext(),
                        new JobEventListener(taskLocation, getExecutionContext()));
    }

    @Override
    public void close() throws IOException {
        super.close();
        if (managedCoordinatorRuntime != null) {
            managedCoordinatorRuntime.close();
        }
        if (enumerator != null) {
            enumerator.close();
            enumeratorContext.getEventListener().onEvent(new EnumeratorCloseEvent());
        }
        progress.done();
    }

    @SuppressWarnings("unchecked")
    public SourceSplitEnumeratorTask(
            long jobID, TaskLocation taskID, SourceAction<?, SplitT, ?> source) {
        this(jobID, taskID, source, ManagedSourceRuntimeSelection.legacy());
    }

    @SuppressWarnings("unchecked")
    public SourceSplitEnumeratorTask(
            long jobID,
            TaskLocation taskID,
            SourceAction<?, SplitT, ?> source,
            ManagedSourceRuntimeSelection runtimeSelection) {
        super(jobID, taskID);
        this.source = (SourceAction<?, SplitT, Serializable>) source;
        this.runtimeSelection = runtimeSelection;
        this.currState = SeaTunnelTaskState.CREATED;
    }

    @NonNull @Override
    public ProgressState call() throws Exception {
        stateProcess();
        return progress.toState();
    }

    @Override
    public void triggerBarrier(Barrier barrier) throws Exception {
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime.admitBarrier(barrier);
            return;
        }
        long startTime = System.currentTimeMillis();

        log.debug("split enumer trigger barrier [{}]", barrier);
        if (barrier.prepareClose(this.taskLocation)) {
            this.prepareCloseTriggered = true;
            this.prepareCloseBarrierId.set(barrier.getId());
        }
        final long barrierId = barrier.getId();
        Serializable snapshotState = null;
        byte[] serialize = null;
        // Do not modify this lock object, as it is also used in the SourceSplitEnumerator.
        synchronized (enumeratorContext) {
            if (barrier.snapshot()) {
                snapshotState = enumerator.snapshotState(barrierId);
                serialize = enumeratorStateSerializer.serialize(snapshotState);
            }
            log.debug("source split enumerator send state [{}] to master", snapshotState);
            sendToActiveReader(barrier);
        }
        if (barrier.snapshot()) {
            this.getExecutionContext()
                    .sendToMaster(
                            new TaskAcknowledgeOperation(
                                    this.taskLocation,
                                    (CheckpointBarrier) barrier,
                                    Collections.singletonList(
                                            new ActionSubtaskState(
                                                    ActionStateKey.of(source),
                                                    -1,
                                                    Collections.singletonList(serialize)))))
                    .join();
        }

        log.debug(
                "trigger barrier [{}] finished, cost {}ms. taskLocation [{}]",
                barrier.getId(),
                System.currentTimeMillis() - startTime,
                taskLocation);
    }

    @Override
    public void restoreState(List<ActionSubtaskState> actionStateList) throws Exception {
        log.debug("restoreState for split enumerator [{}]", actionStateList);
        Optional<byte[]> serializedState =
                actionStateList.stream()
                        .map(ActionSubtaskState::getState)
                        .flatMap(Collection::stream)
                        .filter(Objects::nonNull)
                        .findFirst();
        Optional<Serializable> state;
        if (isManagedCoordinatorRuntime() && serializedState.isPresent()) {
            if (!ManagedCoordinatorCheckpointStateSerializer.isManagedState(
                    serializedState.get())) {
                throw new IllegalStateException(
                        "Cannot restore a managed Source coordinator from legacy state");
            }
            ManagedCoordinatorCheckpointState restored =
                    managedCoordinatorRuntime.restoreRuntimeState(serializedState.get());
            state =
                    Optional.of(
                            enumeratorStateSerializer.deserialize(
                                    restored.getConnectorEnumeratorState()));
        } else if (isManagedCoordinatorRuntime()) {
            state = Optional.empty();
        } else {
            if (serializedState.isPresent()
                    && ManagedCoordinatorCheckpointStateSerializer.isManagedState(
                            serializedState.get())) {
                throw new IllegalStateException(
                        "Cannot silently restore managed Source coordinator state in the legacy lane");
            }
            state =
                    serializedState.map(
                            bytes -> sneaky(() -> enumeratorStateSerializer.deserialize(bytes)));
        }
        if (state.isPresent()) {
            this.enumerator =
                    this.source.getSource().restoreEnumerator(enumeratorContext, state.get());
        } else {
            this.enumerator = this.source.getSource().createEnumerator(enumeratorContext);
        }
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime.setEnumerator(enumerator);
        }
        enumerator.open();
        enumeratorContext.getEventListener().onEvent(new EnumeratorOpenEvent());
        restoreComplete.complete(null);
        log.debug("restoreState split enumerator [{}] finished", actionStateList);
    }

    public Serializer<SplitT> getSplitSerializer() throws ExecutionException, InterruptedException {
        if (splitSerializer == null) {
            getEnumerator();
        }
        return splitSerializer;
    }

    public synchronized void addSplitsBack(List<SplitT> splits, int subtaskId)
            throws ExecutionException, InterruptedException {
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime.admitLegacyRestoredSplits(splits, subtaskId);
            return;
        }
        getEnumerator().addSplitsBack(splits, subtaskId);
    }

    /**
     * Transfers operation-owned serialized splits without deserializing connector state on an
     * operation thread.
     *
     * @param serializedSplits versioned connector split bytes
     * @param subtaskId failed Reader subtask
     */
    public boolean addSerializedSplitsBack(List<byte[]> serializedSplits, int subtaskId) {
        if (!isManagedCoordinatorRuntime()) {
            throw new IllegalStateException(
                    "Serialized split admission requires the managed coordinator runtime");
        }
        return managedCoordinatorRuntime.admitLegacySerializedRestoredSplits(
                serializedSplits, subtaskId);
    }

    public void receivedReader(TaskLocation readerId, Address memberAddr)
            throws InterruptedException, ExecutionException {
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime.admitLegacyRegistration(readerId, memberAddr);
            return;
        }
        log.info("received reader register, readerID: " + readerId);

        SourceSplitEnumerator<SplitT, Serializable> enumerator = getEnumerator();
        int readerIndex = readerId.getTaskIndex();
        boolean needResignalNoMoreSplits;
        this.addTaskMemberMapping(readerId, memberAddr);
        synchronized (enumeratorContext) {
            enumerator.registerReader(readerIndex);
            needResignalNoMoreSplits = enumeratorContext.hasNoMoreSplitsSignaled(readerIndex);
        }
        if (needResignalNoMoreSplits) {
            log.info(
                    "Reader [{}] re-registered after failover. Re-signaling NoMoreSplitsEvent.",
                    readerIndex);
            enumeratorContext.signalNoMoreSplits(readerIndex);
        }
        int taskSize = taskMemberMapping.size();
        if (maxReaderSize == taskSize) {
            // Cross-class invariant: a reader's restoreState() synchronously delivers its
            // checkpoint-restored splits to the enumerator (RestoredSplitOperation) before it
            // registers, and run() only fires after every reader has registered below. So in a
            // clean full-pipeline restart the restored splits normally reach the assigner while
            // the enumerator is not running yet. That ordering is not guaranteed (multi-reader
            // interleaving, retry-induced delay), so IncrementalSourceEnumerator.addSplitsBack()
            // defensively re-runs assignment when the enumerator is already running.
            readerRegisterComplete = true;
            log.debug(String.format("reader register complete, current task size %d", taskSize));
        } else {
            log.debug(
                    String.format(
                            "current task size %d, need size %d to complete register",
                            taskSize, maxReaderSize));
        }
    }

    public void requestSplit(long taskIndex) throws ExecutionException, InterruptedException {
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime.admitLegacySplitRequest((int) taskIndex);
            return;
        }
        getEnumerator().handleSplitRequest((int) taskIndex);
    }

    public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent)
            throws ExecutionException, InterruptedException {
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime.admitLegacySourceEvent(subtaskId, sourceEvent);
            return;
        }
        getEnumerator().handleSourceEvent(subtaskId, sourceEvent);
    }

    public void addTaskMemberMapping(TaskLocation taskID, Address memberAdder) {
        taskMemberMapping.put(taskID, memberAdder);
        taskIDToTaskLocationMapping.put(taskID.getTaskID(), taskID);
        taskIndexToTaskLocationMapping.put(taskID.getTaskIndex(), taskID);
        unfinishedReaders.add(taskID.getTaskID());
    }

    public Address getTaskMemberAddress(long taskID) {
        return taskMemberMapping.get(taskIDToTaskLocationMapping.get(taskID));
    }

    public TaskLocation getTaskMemberLocation(long taskID) {
        return taskIDToTaskLocationMapping.get(taskID);
    }

    public Address getTaskMemberAddressByIndex(int taskIndex) {
        return taskMemberMapping.get(taskIndexToTaskLocationMapping.get(taskIndex));
    }

    public TaskLocation getTaskMemberLocationByIndex(int taskIndex) {
        return taskIndexToTaskLocationMapping.get(taskIndex);
    }

    private SourceSplitEnumerator<SplitT, Serializable> getEnumerator()
            throws InterruptedException, ExecutionException {
        // (restoreComplete == null) means that the Task has not yet executed Init, so we need to
        // wait.
        while (null == restoreComplete) {
            log.warn("Task init is not complete, try to get it again after 200 ms");
            Thread.sleep(200);
        }
        restoreComplete.get();
        return enumerator;
    }

    public void readerFinished(TaskLocation taskLocation) {
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime.admitLegacyReaderFinished(taskLocation);
            return;
        }
        unfinishedReaders.remove(taskLocation.getTaskID());
        if (unfinishedReaders.isEmpty()) {
            prepareCloseStatus = true;
        } else if (Boundedness.UNBOUNDED.equals(this.source.getSource().getBoundedness())) {
            log.info(
                    "Send close idle reader {} operation of unbounded job. {}",
                    taskLocation.getTaskIndex(),
                    taskLocation);
            this.getExecutionContext()
                    .sendToMaster(new CloseIdleReaderOperation(jobID, taskLocation))
                    .join();
        }
    }

    private void stateProcess() throws Exception {
        switch (currState) {
            case INIT:
                currState = WAITING_RESTORE;
                reportTaskStatus(WAITING_RESTORE);
                break;
            case WAITING_RESTORE:
                boolean bootstrapProgress = false;
                if (isManagedCoordinatorRuntime() && restoreComplete.isDone()) {
                    bootstrapProgress = managedCoordinatorRuntime.runOneTurn();
                }
                if (restoreComplete.isDone() && readerRegisterComplete) {
                    currState = READY_START;
                    reportTaskStatus(READY_START);
                } else if (!bootstrapProgress) {
                    Thread.sleep(100);
                }
                break;
            case READY_START:
                if (startCalled) {
                    currState = STARTING;
                } else {
                    Thread.sleep(100);
                }
                break;
            case STARTING:
                currState = RUNNING;
                log.info("received enough reader, starting enumerator...");
                enumerator.run();
                break;
            case RUNNING:
                // The reader closes automatically after reading
                if (prepareCloseStatus) {
                    this.getExecutionContext()
                            .sendToMaster(new LastCheckpointNotifyOperation(jobID, taskLocation));
                    currState = PREPARE_CLOSE;
                } else if (prepareCloseTriggered) {
                    currState = PREPARE_CLOSE;
                } else if (isManagedCoordinatorRuntime()) {
                    if (!managedCoordinatorRuntime.runOneTurn()) {
                        managedCoordinatorRuntime.awaitProgress(
                                managedSourceRuntimeConfig.getIdleWaitMillis());
                    }
                } else {
                    Thread.sleep(100);
                }
                break;
            case PREPARE_CLOSE:
                if (closeCalled) {
                    currState = CLOSED;
                } else if (isManagedCoordinatorRuntime()
                        && managedCoordinatorRuntime.runOneTurn()) {
                    // Keep draining checkpoint notifications until the final checkpoint closes
                    // the bounded Source. Otherwise closeCalled can never be set.
                } else {
                    Thread.sleep(100);
                }
                break;
            case CLOSED:
                this.close();
                return;
                // TODO support cancel by outside
            case CANCELLING:
                this.close();
                currState = CANCELED;
                return;
            default:
                throw new IllegalArgumentException("Unknown Enumerator State: " + currState);
        }
    }

    public Set<Integer> getRegisteredReaders() {
        if (isManagedCoordinatorRuntime()) {
            return managedCoordinatorRuntime.readyReaderSubtasks();
        }
        return taskMemberMapping.keySet().stream()
                .map(TaskLocation::getTaskIndex)
                .collect(Collectors.toSet());
    }

    private void sendToActiveReader(Barrier barrier) {
        List<InvocationFuture<?>> futures = new ArrayList<>();
        taskMemberMapping.forEach(
                (location, address) -> {
                    if (barrier.closedTasks().contains(location)) {
                        return;
                    }
                    log.debug(
                            "split enumerator send to read--size: {}, location: {}, address: {}",
                            taskMemberMapping.size(),
                            location,
                            address.toString());
                    futures.add(
                            this.getExecutionContext()
                                    .sendToMember(
                                            new BarrierFlowOperation(barrier, location), address));
                });
        futures.forEach(InvocationFuture::join);
    }

    @Override
    public Set<URL> getJarsUrl() {
        return new HashSet<>(source.getJarUrls());
    }

    @Override
    public Set<ConnectorJarIdentifier> getConnectorPluginJars() {
        return new HashSet<>(source.getConnectorJarIdentifiers());
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime.admitCheckpointComplete(checkpointId);
            return;
        }
        getEnumerator().notifyCheckpointComplete(checkpointId);
        if (prepareCloseBarrierId.get() == checkpointId) {
            closeCall();
        }
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) throws Exception {
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime.admitCheckpointAborted(checkpointId);
            return;
        }
        getEnumerator().notifyCheckpointAborted(checkpointId);
        if (prepareCloseBarrierId.get() == checkpointId) {
            closeCall();
        }
    }

    @Override
    public void notifyCheckpointEnd(long checkpointId) throws Exception {
        if (isManagedCoordinatorRuntime()) {
            managedCoordinatorRuntime.admitCheckpointEnd(checkpointId);
        }
    }

    public boolean isManagedCoordinatorRuntime() {
        return runtimeSelection != null && runtimeSelection.getMode().hasManagedCoordinator();
    }

    public SourceCommandAdmissionStatus admitManagedReaderRegistration(
            ManagedSourceRegistration registration) {
        if (!isManagedCoordinatorRuntime() || managedCoordinatorRuntime == null) {
            return SourceCommandAdmissionStatus.STALE_TARGET;
        }
        return managedCoordinatorRuntime.admitRegistration(registration);
    }

    public SourceCommandAdmissionAck admitManagedCoordinatorCommand(SourceCommandEnvelope command) {
        if (!isManagedCoordinatorRuntime() || managedCoordinatorRuntime == null) {
            return SourceCommandAdmissionAck.of(
                    SourceCommandAdmissionStatus.STALE_TARGET,
                    command,
                    -1L,
                    0L,
                    "Source coordinator is in the legacy lane");
        }
        return managedCoordinatorRuntime.admitReaderCommand(command);
    }

    public void dispatchManagedSourceSplits(int subtask, List<SplitT> splits) {
        managedCoordinatorRuntime.dispatchSplits(subtask, splits);
    }

    /** Returns whether managed discovery may safely create additional assignments. */
    public boolean isManagedAssignmentCapacityAvailable() {
        return managedCoordinatorRuntime.canAcceptAssignments();
    }

    public void signalManagedNoMoreSplits(int subtask) {
        managedCoordinatorRuntime.signalNoMoreSplits(subtask);
    }

    public void sendManagedEventToReader(int subtask, SourceEvent event) {
        managedCoordinatorRuntime.sendEventToReader(subtask, event);
    }

    public CoordinatorScheduler getManagedCoordinatorScheduler() {
        if (!isManagedCoordinatorRuntime() || managedCoordinatorRuntime == null) {
            throw new UnsupportedOperationException(
                    "CoordinatorScheduler is unavailable in the legacy Source lane");
        }
        return managedCoordinatorRuntime.getScheduler();
    }

    public void managedReaderRegistered(int currentReaderCount) {
        readerRegisterComplete = currentReaderCount == maxReaderSize;
    }

    public void managedReaderFinished(TaskLocation readerLocation) {
        unfinishedReaders.remove(readerLocation.getTaskID());
        if (unfinishedReaders.isEmpty()) {
            prepareCloseStatus = true;
        } else if (Boundedness.UNBOUNDED.equals(source.getSource().getBoundedness())) {
            getExecutionContext().sendToMaster(new CloseIdleReaderOperation(jobID, readerLocation));
        }
    }

    public void managedPrepareCloseTriggered(long checkpointId) {
        prepareCloseTriggered = true;
        prepareCloseBarrierId.set(checkpointId);
    }

    public void managedCheckpointCallbackFinished(long checkpointId) {
        if (prepareCloseBarrierId.get() == checkpointId) {
            closeCall();
        }
    }

    public SourceAction<?, SplitT, Serializable> getSourceAction() {
        return source;
    }

    public ManagedSourceRuntimeSelection getRuntimeSelection() {
        return runtimeSelection;
    }
}
