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

package org.apache.seatunnel.engine.server.task.flow;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.DynamicLookupBootstrapReader;
import org.apache.seatunnel.api.source.FactSourceGateCapability;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceGateCommand;
import org.apache.seatunnel.api.source.SourceGateState;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.event.ReaderCloseEvent;
import org.apache.seatunnel.api.source.event.ReaderOpenEvent;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.checkpoint.InternalCheckpointListener;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.dag.physical.config.IntermediateQueueConfig;
import org.apache.seatunnel.engine.server.dag.physical.config.SourceConfig;
import org.apache.seatunnel.engine.server.event.JobEventListener;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.SeaTunnelSourceCollector;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.TaskRuntimeException;
import org.apache.seatunnel.engine.server.task.context.SourceReaderContext;
import org.apache.seatunnel.engine.server.task.group.AbstractTaskGroupWithIntermediateQueue;
import org.apache.seatunnel.engine.server.task.group.queue.AbstractIntermediateQueue;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RequestSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceNoMoreElementOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceReaderEventOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import com.hazelcast.cluster.Address;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.Setter;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.seatunnel.api.common.metrics.MetricNames.SOURCE_IDLE_NANOS;
import static org.apache.seatunnel.api.common.metrics.MetricNames.SOURCE_READ_NANOS;
import static org.apache.seatunnel.engine.server.task.AbstractTask.serializeStates;

/**
 * Runtime lifecycle bridge between the Zeta engine and a connector's {@link SourceReader}.
 *
 * <p>This class manages the full lifecycle of a source reader within a Zeta worker task, including:
 *
 * <ul>
 *   <li>Creating and opening the {@link SourceReader} from the {@link SourceAction}
 *   <li>Registering with the remote {@link org.apache.seatunnel.api.source.SourceSplitEnumerator}
 *       and requesting splits
 *   <li>Running the core read loop via {@link #collect()}
 *   <li>Handling checkpoint barriers with proper checkpoint-lock synchronization
 *   <li>Coordinating schema-change signals (before/after checkpoint phases)
 * </ul>
 *
 * @param <T> the type of records produced by the source
 * @param <SplitT> the type of source splits
 */
@Slf4j
public class SourceFlowLifeCycle<T, SplitT extends SourceSplit> extends ActionFlowLifeCycle
        implements InternalCheckpointListener {

    private static final long SCHEMA_CHANGE_SLEEP_MS = 200L;
    private static final long SCHEMA_CHANGE_SLEEP_NS =
            TimeUnit.MILLISECONDS.toNanos(SCHEMA_CHANGE_SLEEP_MS);
    private static final long IDLE_SLEEP_MS = 100L;
    private static final long IDLE_SLEEP_NS = TimeUnit.MILLISECONDS.toNanos(IDLE_SLEEP_MS);

    /** Magic bytes used to fence dynamic lookup fact gate state from legacy split bytes. */
    private static final int SOURCE_GATE_STATE_MAGIC = 0x53544754;

    /** Current outer envelope version for dynamic lookup fact gate state. */
    private static final int SOURCE_GATE_STATE_VERSION = 1;

    /** SHA-256 digest length stored in the dynamic lookup fact gate state envelope. */
    private static final int SOURCE_GATE_STATE_DIGEST_LENGTH = 32;

    private final SourceAction<T, SplitT, ?> sourceAction;
    private final SourceConfig sourceConfig;
    private final TaskLocation enumeratorTaskLocation;

    private Address enumeratorTaskAddress;

    // Volatile: cancel() reads it from the engine cancel thread while the task thread may still be
    // creating the reader in init().
    private volatile SourceReader<T, SplitT> reader;

    private transient Serializer<SplitT> splitSerializer;

    private final int indexID;

    private final TaskLocation currentTaskLocation;

    @Setter private SeaTunnelSourceCollector<T> collector;

    private final MetricsContext metricsContext;
    private final EventListener eventListener;
    private SourceReader.Context context;

    private transient Counter sourceReadNs;
    private transient Counter sourceIdleNs;

    private final AtomicReference<SchemaChangePhase> schemaChangePhase = new AtomicReference<>();

    /**
     * Hands the checkpoint lock from the reader thread to barrier and timer-flush injectors. The
     * reader holds the lock for the whole of {@code pollNext} and immediately re-enters the next
     * poll, so without this explicit handoff a barrier thread parked on the unfair monitor can lose
     * the race for many consecutive polls; under backpressure each poll can last seconds.
     */
    private final SourceCheckpointLockHandoff checkpointLockHandoff =
            new SourceCheckpointLockHandoff();

    private final long flushIntervalMs;

    private transient volatile ScheduledFuture<?> flushFuture;
    private transient BlockingQueue<SourceGateCommand> gateCommandQueue;
    private transient FactSourceGateCapability factGateCapability;

    /**
     * Constructs an ordinary source lifecycle for callers without lookup roles.
     *
     * <p>Keep this signature so ordinary sources continue to use native split snapshot state.
     */
    public SourceFlowLifeCycle(
            SourceAction<T, SplitT, ?> sourceAction,
            int indexID,
            TaskLocation enumeratorTaskLocation,
            SeaTunnelTask runningTask,
            TaskLocation currentTaskLocation,
            CompletableFuture<Void> completableFuture,
            MetricsContext metricsContext,
            long flushIntervalMs) {
        this(
                sourceAction,
                new SourceConfig(),
                indexID,
                enumeratorTaskLocation,
                runningTask,
                currentTaskLocation,
                completableFuture,
                metricsContext,
                flushIntervalMs);
    }

    public SourceFlowLifeCycle(
            SourceAction<T, SplitT, ?> sourceAction,
            SourceConfig sourceConfig,
            int indexID,
            TaskLocation enumeratorTaskLocation,
            SeaTunnelTask runningTask,
            TaskLocation currentTaskLocation,
            CompletableFuture<Void> completableFuture,
            MetricsContext metricsContext,
            long flushIntervalMs) {
        super(sourceAction, runningTask, completableFuture);
        this.sourceAction = sourceAction;
        this.sourceConfig = sourceConfig;
        this.indexID = indexID;
        this.enumeratorTaskLocation = enumeratorTaskLocation;
        this.currentTaskLocation = currentTaskLocation;
        this.metricsContext = metricsContext;
        this.flushIntervalMs = flushIntervalMs;
        this.eventListener =
                new JobEventListener(currentTaskLocation, runningTask.getExecutionContext());
    }

    /**
     * Initializes the source reader and supporting components.
     *
     * <p>This method creates the split serializer from the {@link SourceAction}, builds a {@link
     * SourceReaderContext} for the reader, creates the {@link SourceReader} instance, and resolves
     * the remote enumerator's network address.
     *
     * @throws Exception if reader creation or enumerator address resolution fails
     */
    @Override
    public void init() throws Exception {
        this.splitSerializer = sourceAction.getSource().getSplitSerializer();
        this.context =
                new SourceReaderContext(
                        indexID,
                        sourceAction.getSource().getBoundedness(),
                        this,
                        metricsContext,
                        eventListener);
        this.sourceReadNs = metricsContext.counter(SOURCE_READ_NANOS + "#" + sourceAction.getId());
        this.sourceIdleNs = metricsContext.counter(SOURCE_IDLE_NANOS + "#" + sourceAction.getId());
        this.reader = sourceAction.getSource().createReader(context);
        if (sourceConfig.isDynamicLookupDimension()) {
            if (!(reader instanceof DynamicLookupBootstrapReader)) {
                throw new TaskRuntimeException(
                        "Dynamic lookup dimension source requires DynamicLookupBootstrapReader: "
                                + sourceAction.getName());
            }
            ((DynamicLookupBootstrapReader) reader).prepareDynamicLookupDimension();
        }
        if (sourceConfig.isDynamicLookupFactGate()) {
            if (!(reader instanceof FactSourceGateCapability)) {
                throw new TaskRuntimeException(
                        "Dynamic lookup fact source requires FactSourceGateCapability: "
                                + sourceAction.getName());
            }
            this.factGateCapability = (FactSourceGateCapability) reader;
            this.factGateCapability.prepareClosedGate();
        }
        this.enumeratorTaskAddress = getEnumeratorTaskAddress();
    }

    /**
     * Opens the source reader and registers this reader with the remote split enumerator.
     *
     * <p>Fires a {@link ReaderOpenEvent}, delegates to {@link SourceReader#open()}, and then calls
     * {@link #register()} to notify the enumerator that this reader is ready to receive splits.
     *
     * @throws Exception if the reader fails to open or registration fails
     */
    @Override
    public void open() throws Exception {
        context.getEventListener().onEvent(new ReaderOpenEvent());
        if (sourceConfig.isDynamicLookupFactGate()) {
            this.gateCommandQueue =
                    openGateCommandQueue(sourceConfig.getDynamicLookupGateCommandQueue());
        }
        reader.open();
        register();
    }

    @Override
    public void cancel() {
        if (reader != null) {
            reader.cancel();
        }
    }

    /**
     * Timer callback invoked by the {@code timerFlushWorker} thread pool.
     *
     * <p>Acquires the {@code checkpointLock} (the same monitor that {@link #triggerBarrier} uses)
     * so that flush signals and barriers are strictly serialized — a FlushSignal either completes
     * entirely before a Barrier or queues behind it, never crossing it.
     */
    private void onTimerTick() {
        if (prepareClose) {
            return;
        }
        // Timer ticks contend on the same monitor as barriers. Register before contending so a
        // busy reader cannot repeatedly reacquire the monitor ahead of the shared timer worker.
        checkpointLockHandoff.injectorArriving();
        try {
            synchronized (collector.getCheckpointLock()) {
                // A closing barrier may have acquired the monitor while this tick was waiting.
                if (!prepareClose) {
                    collector.sendFlushSignal(
                            currentTaskLocation.getJobId(), currentTaskLocation.getTaskID());
                }
            }
        } catch (Exception e) {
            log.warn("Failed to broadcast FlushSignal from task {}", currentTaskLocation, e);
        } finally {
            checkpointLockHandoff.injectorFinished();
        }
    }

    private Address getEnumeratorTaskAddress() throws ExecutionException, InterruptedException {
        return (Address)
                runningTask
                        .getExecutionContext()
                        .sendToMaster(new GetTaskGroupAddressOperation(enumeratorTaskLocation))
                        .get();
    }

    @Override
    public void close() throws IOException {
        try {
            context.getEventListener().onEvent(new ReaderCloseEvent());
            reader.close();
            super.close();
        } finally {
            closeFlushTimer();
        }
    }

    @Override
    public void hook() throws IOException {
        startFlushTimer();
    }

    /**
     * Core read loop that polls the source reader for the next batch of records.
     *
     * <p>This method is called repeatedly by the task execution loop. It performs the following:
     *
     * <ol>
     *   <li>If {@code prepareClose} is set, the reader is shutting down and this method sleeps to
     *       yield the thread.
     *   <li>If a schema change is in progress, reading is paused until the schema-change checkpoint
     *       completes.
     *   <li>Otherwise, calls {@link SourceReader#pollNext} to fetch records. If no records were
     *       produced, sleeps briefly to avoid busy-waiting.
     *   <li>After polling, checks for schema-change signals from the collector. If a before or
     *       after schema-change signal is captured, it initiates the corresponding schema-change
     *       checkpoint phase and pauses further collection until the checkpoint completes.
     * </ol>
     *
     * <p><b>Checkpoint lock interaction:</b> The reader holds the checkpoint lock during {@code
     * pollNext}. After a non-empty poll, and before polling again, the reader waits on {@link
     * SourceCheckpointLockHandoff} while a barrier injector ({@link #triggerBarrier(Barrier)}) or
     * timer-flush tick has announced itself, so the reader cannot repeatedly overtake that
     * contender at poll boundaries. The poll already in progress and downstream delivery must still
     * finish; this is not a wall-clock bound. The wait is accounted as source idle time.
     *
     * @throws Exception if polling or schema-change triggering fails
     */
    public void collect() throws Exception {
        boolean metricsEnabled = runningTask != null && runningTask.isObservabilityEnabled();
        if (!prepareClose) {
            if (schemaChanging()) {
                log.debug("schema is changing, stop reader collect records");
                if (metricsEnabled) {
                    sourceIdleNs.inc(SCHEMA_CHANGE_SLEEP_NS);
                }
                Thread.sleep(SCHEMA_CHANGE_SLEEP_MS);
                return;
            }

            drainGateCommands();
            collector.resetEmptyThisPollNext();
            long startNs = metricsEnabled ? System.nanoTime() : 0L;
            reader.pollNext(collector);
            long pollCostNs = metricsEnabled ? (System.nanoTime() - startNs) : 0L;
            if (collector.isEmptyThisPollNext()) {
                if (metricsEnabled) {
                    sourceIdleNs.inc(pollCostNs);
                    sourceIdleNs.inc(IDLE_SLEEP_NS);
                }
                Thread.sleep(IDLE_SLEEP_MS);
            } else {
                if (metricsEnabled) {
                    sourceReadNs.inc(pollCostNs);
                }
                collector.resetEmptyThisPollNext();
                /*
                 * The reader owned the checkpoint lock inside SourceReader#pollNext(Collector)
                 * and has released it here. A checkpoint or savepoint thread waiting in
                 * SourceFlowLifeCycle#triggerBarrier(Barrier) contends for the same unfair
                 * monitor and would usually lose to the reader's immediate re-entry, so the
                 * reader explicitly yields until every announced barrier or timer-flush
                 * injector has finished. The former Thread.sleep(0L) only yielded the CPU and
                 * did not prevent that race.
                 */
                long handoffWaitNs = checkpointLockHandoff.awaitInjectors();
                if (metricsEnabled) {
                    sourceIdleNs.inc(handoffWaitNs);
                }
            }

            if (collector.captureSchemaChangeBeforeCheckpointSignal()) {
                if (schemaChangePhase.get() != null) {
                    throw new IllegalStateException(
                            "previous schema changes in progress, schemaChangePhase: "
                                    + schemaChangePhase.get());
                }
                schemaChangePhase.set(SchemaChangePhase.createBeforePhase());
                runningTask.triggerSchemaChangeBeforeCheckpoint().get();
                log.info("triggered schema-change-before checkpoint, stopping collect data");
            } else if (collector.captureSchemaChangeAfterCheckpointSignal()) {
                if (schemaChangePhase.get() != null) {
                    throw new IllegalStateException(
                            "previous schema changes in progress, schemaChangePhase: "
                                    + schemaChangePhase.get());
                }
                schemaChangePhase.set(SchemaChangePhase.createAfterPhase());
                runningTask.triggerSchemaChangeAfterCheckpoint().get();
                log.info("triggered schema-change-after checkpoint, stopping collect data");
            }
        } else {
            if (metricsEnabled) {
                sourceIdleNs.inc(IDLE_SLEEP_NS);
            }
            Thread.sleep(IDLE_SLEEP_MS);
        }
    }

    /**
     * Signals that this reader has no more data to produce.
     *
     * <p>Sets the {@code prepareClose} flag to {@code true} and sends a {@link
     * SourceNoMoreElementOperation} to the remote enumerator, deregistering this reader from
     * further split assignment.
     *
     * @throws RuntimeException if the deregistration message fails to send
     */
    public void signalNoMoreElement() {
        // ready close this reader
        try {
            this.prepareClose = true;
            runningTask
                    .getExecutionContext()
                    .sendToMember(
                            new SourceNoMoreElementOperation(
                                    currentTaskLocation, enumeratorTaskLocation),
                            enumeratorTaskAddress)
                    .get();
        } catch (Exception e) {
            log.warn("source close failed", e);
            throw new RuntimeException(e);
        }
    }

    /**
     * Registers this reader with the remote split enumerator.
     *
     * <p>Sends a {@link SourceRegisterOperation} to the enumerator at the previously resolved
     * address, informing it that this reader subtask is ready to receive splits.
     *
     * @throws RuntimeException if registration fails due to communication errors
     */
    private void register() {
        try {
            runningTask
                    .getExecutionContext()
                    .sendToMember(
                            new SourceRegisterOperation(
                                    currentTaskLocation, enumeratorTaskLocation),
                            enumeratorTaskAddress)
                    .get();
        } catch (InterruptedException | ExecutionException e) {
            log.warn("source register failed.", e);
            throw new RuntimeException(e);
        }
    }

    private void startFlushTimer() {
        if (flushIntervalMs <= 0) {
            return;
        }
        flushFuture =
                runningTask
                        .getExecutionContext()
                        .getTaskExecutionService()
                        .registerTimerFlushTask(
                                currentTaskLocation, this::onTimerTick, flushIntervalMs);
        log.info(
                "Registered flush timer for source task {}, intervalMs={}",
                currentTaskLocation,
                flushIntervalMs);
    }

    private void closeFlushTimer() {
        if (flushFuture == null) {
            return;
        }
        try {
            runningTask
                    .getExecutionContext()
                    .getTaskExecutionService()
                    .closeTimerFlushTask(currentTaskLocation);
        } catch (Exception e) {
            log.warn("Failed to close flush timer for task {}", currentTaskLocation, e);
        }
        flushFuture = null;
    }

    /**
     * Sends a split request to the remote split enumerator.
     *
     * <p>Sends a {@link RequestSplitOperation} to the enumerator, requesting new splits to be
     * assigned to this reader. The enumerator will respond asynchronously by calling {@link
     * #receivedSplits(List)}.
     *
     * @throws RuntimeException if the split request fails due to communication errors
     */
    public void requestSplit() {
        try {
            runningTask
                    .getExecutionContext()
                    .sendToMember(
                            new RequestSplitOperation(currentTaskLocation, enumeratorTaskLocation),
                            enumeratorTaskAddress)
                    .get();
        } catch (InterruptedException | ExecutionException e) {
            log.warn("source request split failed.", e);
            throw new RuntimeException(e);
        }
    }

    public void sendSourceEventToEnumerator(SourceEvent sourceEvent) {
        try {
            runningTask
                    .getExecutionContext()
                    .sendToMember(
                            new SourceReaderEventOperation(
                                    enumeratorTaskLocation, currentTaskLocation, sourceEvent),
                            enumeratorTaskAddress)
                    .get();
        } catch (InterruptedException | ExecutionException e) {
            log.warn("source request split failed.", e);
            throw new RuntimeException(e);
        }
    }

    /**
     * Handles splits received from the remote split enumerator.
     *
     * <p>If the split list is empty, it indicates that the enumerator has no more splits to assign,
     * and {@link SourceReader#handleNoMoreSplits()} is called. Otherwise, the splits are forwarded
     * to the reader via {@link SourceReader#addSplits(List)}.
     *
     * @param splits the list of splits assigned by the enumerator; an empty list signals no more
     *     splits
     */
    public void receivedSplits(List<SplitT> splits) {
        if (splits.isEmpty()) {
            reader.handleNoMoreSplits();
        } else {
            reader.addSplits(splits);
        }
    }

    private BlockingQueue<SourceGateCommand> openGateCommandQueue(IntermediateQueueConfig config) {
        if (config == null) {
            throw new TaskRuntimeException("Dynamic lookup fact gate command queue is missing");
        }
        if (!(runningTask.getTaskGroup() instanceof AbstractTaskGroupWithIntermediateQueue)) {
            throw new TaskRuntimeException(
                    "Dynamic lookup fact gate requires an intermediate-queue task group");
        }
        AbstractIntermediateQueue<?> queue =
                ((AbstractTaskGroupWithIntermediateQueue) runningTask.getTaskGroup())
                        .getQueueCache(
                                config.getQueueID(),
                                config.getCapacity(),
                                runningTask.getMetricsContext());
        Object rawQueue = queue.getIntermediateQueue();
        if (!(rawQueue instanceof BlockingQueue)) {
            throw new TaskRuntimeException(
                    "Dynamic lookup fact gate requires blocking command queue");
        }
        @SuppressWarnings("unchecked")
        BlockingQueue<SourceGateCommand> typedQueue = (BlockingQueue<SourceGateCommand>) rawQueue;
        return typedQueue;
    }

    private void drainGateCommands() throws Exception {
        if (gateCommandQueue == null || factGateCapability == null) {
            return;
        }
        SourceGateCommand command;
        while ((command = gateCommandQueue.poll()) != null) {
            factGateCapability.applyGateCommand(command);
        }
    }

    /**
     * Delivers a source event sent by the remote split enumerator to this reader.
     *
     * <p>This runs on a Hazelcast operation thread, not the reader's task thread, so the
     * implementation must be safe against concurrent access with the {@code pollNext} loop. The
     * event is dispatched to {@link SourceReader#handleSourceEvent(SourceEvent)}, which connectors
     * such as the CDC sources use to receive enumerator acknowledgements.
     *
     * @param sourceEvent the event sent by the enumerator
     */
    public void receivedSourceEvent(SourceEvent sourceEvent) {
        reader.handleSourceEvent(sourceEvent);
    }

    /**
     * Injects a checkpoint barrier into the record stream.
     *
     * <p>This method acquires the {@code checkpointLock} on the collector to ensure mutual
     * exclusion with the reader's {@code pollNext} calls. While holding the lock, it:
     *
     * <ol>
     *   <li>Propagates the {@code prepareClose} flag if the barrier targets this task
     *   <li>Snapshots the reader state (if the barrier requires a snapshot) and registers it with
     *       the running task
     *   <li>Acknowledges the barrier and sends it downstream as a {@link Record}
     * </ol>
     *
     * <p>After releasing the lock, if the barrier carries a schema-change checkpoint type, the
     * method associates the barrier's checkpoint ID with the current {@link SchemaChangePhase}.
     * This locks the collect loop until the schema-change checkpoint completes or is aborted.
     *
     * @param barrier the checkpoint or savepoint barrier to inject
     * @throws Exception if state snapshotting or barrier acknowledgment fails
     */
    public void triggerBarrier(Barrier barrier) throws Exception {
        log.debug("source trigger barrier [{}]", barrier);

        long startTime = System.currentTimeMillis();

        // Announce before contending for the lock so the reader thread, which re-enters the lock
        // for every poll, stops polling until this barrier has been injected; withdraw in finally
        // so a failed injection can never leave the reader parked.
        checkpointLockHandoff.injectorArriving();
        try {
            // Block the reader from adding barrier to the collector.
            synchronized (collector.getCheckpointLock()) {
                // This marker shares the dimension queue with its rows and barrier. Partial
                // bootstrap checkpoints can still complete, but cannot become a fact-gate
                // activation anchor.
                if (barrier.snapshot()
                        && sourceConfig.isDynamicLookupDimension()
                        && ((DynamicLookupBootstrapReader) reader)
                                .isDynamicLookupBootstrapComplete()) {
                    collector.sendRecordToNext(
                            new Record<>(DynamicLookupBootstrapReader.Status.COMPLETE));
                }
                if (barrier.prepareClose(this.currentTaskLocation)) {
                    this.prepareClose = true;
                }
                if (barrier.snapshot()) {
                    runningTask.addState(
                            barrier,
                            ActionStateKey.of(sourceAction),
                            snapshotSourceState(barrier.getId()));
                }
                // ack after #addState
                runningTask.ack(barrier);
                log.debug("source ack barrier finished, taskId: [{}]", runningTask.getTaskID());
                collector.sendRecordToNext(new Record<>(barrier));
                log.debug("send record to next finished, taskId: [{}]", runningTask.getTaskID());
            }
        } finally {
            checkpointLockHandoff.injectorFinished();
        }

        log.debug(
                "trigger barrier [{}] finished, cost: {}ms. taskLocation: [{}]",
                barrier.getId(),
                System.currentTimeMillis() - startTime,
                currentTaskLocation);

        CheckpointType checkpointType = ((CheckpointBarrier) barrier).getCheckpointType();
        if (checkpointType.isSchemaChangeCheckpoint()) {
            if (schemaChanging()) {
                if (checkpointType.isSchemaChangeBeforeCheckpoint()
                        && schemaChangePhase.get().isBeforePhase()) {
                    schemaChangePhase.get().setCheckpointId(barrier.getId());
                } else if (checkpointType.isSchemaChangeAfterCheckpoint()
                        && schemaChangePhase.get().isAfterPhase()) {
                    schemaChangePhase.get().setCheckpointId(barrier.getId());
                } else {
                    throw new IllegalStateException(
                            String.format(
                                    "schema-change checkpoint[%s,%s] and phase[%s] is not matched",
                                    barrier.getId(),
                                    checkpointType,
                                    schemaChangePhase.get().getPhase()));
                }
                log.info(
                        "lock checkpoint[{}] waiting for complete..., phase: [{}]",
                        barrier.getId(),
                        schemaChangePhase.get().getPhase());
            } else {
                log.debug(
                        "Ignore schema-change checkpoint[{}] on idle task, phase: [{}]",
                        barrier.getId(),
                        checkpointType);
            }
        }
    }

    private boolean schemaChanging() {
        return schemaChangePhase.get() != null;
    }

    /**
     * Notifies the source reader that a checkpoint has been successfully completed.
     *
     * <p>Delegates to {@link SourceReader#notifyCheckpointComplete(long)}, allowing the connector
     * to perform post-commit cleanup such as acknowledging consumed offsets or removing temporary
     * files.
     *
     * @param checkpointId the ID of the completed checkpoint
     * @throws Exception if the reader's post-checkpoint hook fails
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        reader.notifyCheckpointComplete(checkpointId);
    }

    /**
     * Notifies the source reader that a checkpoint has been aborted.
     *
     * <p>Delegates to {@link SourceReader#notifyCheckpointAborted(long)} and then checks whether
     * the aborted checkpoint matches an in-progress schema-change phase. If so, an {@link
     * IllegalStateException} is thrown because a schema-change checkpoint cannot be safely retried
     * once aborted.
     *
     * @param checkpointId the ID of the aborted checkpoint
     * @throws IllegalStateException if the aborted checkpoint is a schema-change checkpoint
     * @throws Exception if the reader's abort notification hook fails
     */
    @Override
    public void notifyCheckpointAborted(long checkpointId) throws Exception {
        reader.notifyCheckpointAborted(checkpointId);
        if (schemaChangePhase.get() != null
                && schemaChangePhase.get().getCheckpointId() == checkpointId) {
            throw new IllegalStateException(
                    String.format(
                            "schema-change checkpoint[%s] is aborted, phase: [%s]",
                            checkpointId, schemaChangePhase.get().getPhase()));
        }
    }

    @Override
    public void notifyCheckpointEnd(long checkpointId) throws Exception {
        if (schemaChangePhase.get() != null
                && schemaChangePhase.get().getCheckpointId() == checkpointId) {
            log.info(
                    "notify schema-change checkpoint[{}] end, phase: [{}]",
                    checkpointId,
                    schemaChangePhase.get().getPhase());
            schemaChangePhase.set(null);
        }
    }

    @Override
    public void restoreState(List<ActionSubtaskState> actionStateList) throws Exception {
        if (actionStateList.isEmpty()) {
            return;
        }
        if (sourceConfig.isDynamicLookupFactGate()) {
            restoreFactGateState(actionStateList);
            return;
        }
        List<byte[]> splits =
                actionStateList.stream()
                        .map(ActionSubtaskState::getState)
                        .flatMap(Collection::stream)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList());
        try {
            runningTask
                    .getExecutionContext()
                    .sendToMember(
                            new RestoredSplitOperation(enumeratorTaskLocation, splits, indexID),
                            enumeratorTaskAddress)
                    .get();
        } catch (InterruptedException | ExecutionException e) {
            log.warn("source request split failed.", e);
            throw new RuntimeException(e);
        }
    }

    /**
     * Snapshots either the native source split state or the dynamic lookup fact gate state.
     *
     * <p>A gated fact source keeps prepared splits behind the reader gate. Persisting them through
     * the regular split list would route restored bytes back through the enumerator and lose the
     * gate's open/no-more-splits ownership metadata.
     */
    private List<byte[]> snapshotSourceState(long checkpointId) throws Exception {
        if (!sourceConfig.isDynamicLookupFactGate()) {
            return serializeStates(splitSerializer, reader.snapshotState(checkpointId));
        }
        if (factGateCapability == null) {
            throw new TaskRuntimeException(
                    "Dynamic lookup fact gate capability is not initialized: "
                            + sourceAction.getName());
        }
        return Collections.singletonList(
                serializeSourceGateState(factGateCapability.snapshotGate(checkpointId)));
    }

    /**
     * Restores a dynamic lookup fact gate state directly into the reader.
     *
     * <p>The restored state must not be delivered to the split enumerator because the reader owns
     * the prepared split bytes until the lookup task durably opens the gate.
     */
    private void restoreFactGateState(List<ActionSubtaskState> actionStateList) throws Exception {
        if (factGateCapability == null) {
            throw new TaskRuntimeException(
                    "Dynamic lookup fact gate capability is not initialized: "
                            + sourceAction.getName());
        }
        List<byte[]> gateStates =
                actionStateList.stream()
                        .map(ActionSubtaskState::getState)
                        .flatMap(Collection::stream)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList());
        if (gateStates.size() != 1) {
            throw new IOException(
                    "Dynamic lookup fact gate restore expects one SourceGateState envelope, but got "
                            + gateStates.size());
        }
        factGateCapability.restoreGateState(deserializeSourceGateState(gateStates.get(0)));
    }

    /**
     * Serializes the fact gate state into a versioned envelope with a SHA-256 payload digest.
     *
     * <p>The outer envelope lets restore fail fast when legacy split bytes are accidentally routed
     * into the dynamic lookup fact-gate path. Package-private for production-codec round-trip
     * tests.
     */
    static byte[] serializeSourceGateState(SourceGateState gateState) throws IOException {
        ByteArrayOutputStream payloadStream = new ByteArrayOutputStream();
        try (ObjectOutputStream objectOutputStream = new ObjectOutputStream(payloadStream)) {
            objectOutputStream.writeObject(gateState);
        }
        byte[] payload = payloadStream.toByteArray();
        byte[] digest = sha256(payload);
        return ByteBuffer.allocate(Integer.BYTES * 3 + payload.length + digest.length)
                .putInt(SOURCE_GATE_STATE_MAGIC)
                .putInt(SOURCE_GATE_STATE_VERSION)
                .putInt(payload.length)
                .put(payload)
                .put(digest)
                .array();
    }

    /**
     * Deserializes and validates a fact gate state envelope before handing ownership to the reader.
     * Package-private so tests exercise the production framing and class allowlist.
     */
    static SourceGateState deserializeSourceGateState(byte[] stateBytes)
            throws IOException, ClassNotFoundException {
        if (stateBytes == null
                || stateBytes.length < Integer.BYTES * 3 + SOURCE_GATE_STATE_DIGEST_LENGTH) {
            throw new IOException("Dynamic lookup fact gate state envelope is truncated");
        }
        ByteBuffer envelope = ByteBuffer.wrap(stateBytes);
        int magic = envelope.getInt();
        if (magic != SOURCE_GATE_STATE_MAGIC) {
            throw new IOException("Invalid dynamic lookup fact gate state magic: " + magic);
        }
        int version = envelope.getInt();
        if (version != SOURCE_GATE_STATE_VERSION) {
            throw new IOException("Unsupported dynamic lookup fact gate state version: " + version);
        }
        int payloadLength = envelope.getInt();
        if (payloadLength < 0
                || envelope.remaining() != payloadLength + SOURCE_GATE_STATE_DIGEST_LENGTH) {
            throw new IOException("Invalid dynamic lookup fact gate state payload length");
        }
        byte[] payload = new byte[payloadLength];
        envelope.get(payload);
        byte[] expectedDigest = new byte[SOURCE_GATE_STATE_DIGEST_LENGTH];
        envelope.get(expectedDigest);
        if (!Arrays.equals(expectedDigest, sha256(payload))) {
            throw new IOException("Dynamic lookup fact gate state SHA-256 digest mismatch");
        }
        try (ObjectInputStream objectInputStream =
                new SourceGateObjectInputStream(new ByteArrayInputStream(payload))) {
            Object gateState = objectInputStream.readObject();
            if (!(gateState instanceof SourceGateState)) {
                throw new IOException(
                        "Unexpected dynamic lookup fact gate state type: " + gateState);
            }
            return (SourceGateState) gateState;
        }
    }

    /** Restricts fact-gate checkpoint payloads to the SourceGateState object graph. */
    private static final class SourceGateObjectInputStream extends ObjectInputStream {

        private SourceGateObjectInputStream(ByteArrayInputStream input) throws IOException {
            super(input);
        }

        @Override
        protected Class<?> resolveClass(ObjectStreamClass descriptor)
                throws IOException, ClassNotFoundException {
            String className = descriptor.getName();
            if (isAllowedClass(className)) {
                return super.resolveClass(descriptor);
            }
            throw new IOException("Rejected dynamic lookup fact gate state class: " + className);
        }

        /**
         * Proxy descriptors are resolved outside {@link #resolveClass}, so reject them explicitly
         * like the Kafka gate and dimension-state streams do; the gate state graph has no proxies.
         */
        @Override
        protected Class<?> resolveProxyClass(String[] interfaces) throws IOException {
            throw new IOException("Dynamic lookup fact gate state must not contain proxy classes");
        }

        private static boolean isAllowedClass(String className) {
            return className.equals("[B")
                    || className.equals("java.lang.String")
                    || className.equals("java.util.ArrayList")
                    || className.equals("java.util.Collections$UnmodifiableCollection")
                    || className.equals("java.util.Collections$UnmodifiableList")
                    || className.equals("java.util.Collections$UnmodifiableRandomAccessList")
                    || className.equals(SourceGateState.class.getName())
                    || className.equals(SourceGateState.PreparedSplit.class.getName());
        }
    }

    private static byte[] sha256(byte[] payload) throws IOException {
        try {
            return MessageDigest.getInstance("SHA-256").digest(payload);
        } catch (NoSuchAlgorithmException e) {
            throw new IOException("SHA-256 is required by the Java runtime", e);
        }
    }

    @Getter
    @ToString
    @RequiredArgsConstructor(access = AccessLevel.PRIVATE)
    private static class SchemaChangePhase implements Serializable {
        private static final String PHASE_CHANGE_BEFORE = "SCHEMA-CHANGE-BEFORE";
        private static final String PHASE_CHANGE_AFTER = "SCHEMA-CHANGE-AFTER";

        private final String phase;
        private volatile long checkpointId = -1;

        public static SchemaChangePhase createBeforePhase() {
            return new SchemaChangePhase(PHASE_CHANGE_BEFORE);
        }

        public static SchemaChangePhase createAfterPhase() {
            return new SchemaChangePhase(PHASE_CHANGE_AFTER);
        }

        public boolean isBeforePhase() {
            return PHASE_CHANGE_BEFORE.equals(phase);
        }

        public boolean isAfterPhase() {
            return PHASE_CHANGE_AFTER.equals(phase);
        }

        public void setCheckpointId(long checkpointId) {
            if (this.checkpointId != -1) {
                throw new IllegalStateException("checkpointId is already set");
            }
            this.checkpointId = checkpointId;
        }
    }
}
