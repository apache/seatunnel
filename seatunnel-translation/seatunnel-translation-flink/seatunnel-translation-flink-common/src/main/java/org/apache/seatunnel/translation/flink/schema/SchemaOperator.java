/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.translation.flink.schema;

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.source.SupportSchemaEvolution;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.schema.SchemaChangeBehavior;
import org.apache.seatunnel.api.table.schema.SchemaChangePolicy;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.event.TableEvent;
import org.apache.seatunnel.api.table.schema.exception.SchemaChangePolicyException;
import org.apache.seatunnel.api.table.schema.exception.SchemaEvolutionErrorCode;
import org.apache.seatunnel.api.table.schema.exception.SchemaEvolutionException;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.translation.flink.metric.FlinkMetricContext;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.runtime.execution.SuppressRestartsException;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;

/**
 * Operator placed after the source to handle schema evolution.
 *
 * <p>Schema change events are NOT processed synchronously in {@link #processElement}. Instead, they
 * are buffered and deferred until an additional checkpoint cycle has completed after the first
 * checkpoint that observed the pending DDL. This wait ensures that when the sink executes ALTER
 * TABLE, all XA transactions from prior checkpoint cycles have been fully committed by the {@code
 * FlinkGlobalCommitter} (which runs asynchronously after {@code notifyCheckpointComplete}), so
 * their metadata locks are released and the ALTER TABLE can acquire an exclusive MDL lock without
 * deadlock.
 *
 * <p>Per checkpoint cycle, at most ONE schema change is applied. If multiple DDLs arrive between
 * two checkpoints, they are processed across successive checkpoint cycles.
 *
 * <p>Flink 1.13 cannot continue checkpointing after some source subtasks have finished. When
 * high-parallelism CDC jobs hit that condition, pending schema changes would otherwise stay blocked
 * forever. Subclasses may override {@link #scheduleFallbackTimer()} to register a version-specific
 * timer that detects the stall and re-enters the task thread via {@link
 * #handleFallbackTimerOnTaskThread()}. Exactly-once jobs fail rather than bypassing the second
 * checkpoint fence; at-least-once jobs may release the DDL through the fallback. The base
 * implementation is a no-op, keeping the common module free of version-specific overhead.
 */
@Slf4j
public class SchemaOperator extends AbstractStreamOperator<SeaTunnelRow>
        implements OneInputStreamOperator<SeaTunnelRow, SeaTunnelRow> {

    private static final int DEFAULT_MAX_BUFFERED_RECORDS = 100000;
    private static final long DEFAULT_MAX_BUFFERED_BYTES = 64L * 1024 * 1024;
    private static final int MIN_ESTIMATED_RECORD_BYTES = 64;
    private static final int CHECKPOINT_WAIT_ROUNDS = 1;
    private static final String DEFAULT_TABLE_KEY = "";
    private static final String SCHEMA_CHANGES_ENABLED_KEY = "schema-changes.enabled";
    private static final String SCHEMA_CHANGE_EVENT_TABLE_ID = "__SCHEMA_CHANGE_EVENT__";
    public static final String METRIC_PENDING_SCHEMA_CHANGES =
            "schemaEvolutionPendingSchemaChanges";
    public static final String METRIC_PENDING_RECORDS = "schemaEvolutionPendingRecords";
    public static final String METRIC_PENDING_BYTES = "schemaEvolutionPendingBytes";
    public static final String METRIC_LAST_APPLY_LATENCY_MS = "schemaEvolutionLastApplyLatencyMs";

    public static final Option<Integer> SCHEMA_CHANGE_BUFFER_MAX_RECORDS =
            Options.key("schema-changes.buffer.max-records")
                    .intType()
                    .defaultValue(DEFAULT_MAX_BUFFERED_RECORDS)
                    .withDescription(
                            "Maximum number of pending records buffered during Flink schema "
                                    + "evolution before failing fast.");

    public static final Option<Long> SCHEMA_CHANGE_BUFFER_MAX_BYTES =
            Options.key("schema-changes.buffer.max-bytes")
                    .longType()
                    .defaultValue(DEFAULT_MAX_BUFFERED_BYTES)
                    .withDescription(
                            "Maximum estimated pending bytes buffered during Flink schema "
                                    + "evolution before failing fast.");

    protected static final long DEFAULT_CHECKPOINT_STALL_TIMEOUT_MS = 15_000L;

    protected String jobId;
    private final SupportSchemaEvolution source;
    private final Config pluginConfig;
    private final boolean exactlyOnceMode;
    protected final long checkpointStallTimeoutMs;
    private final int maxBufferedRecords;
    private final long maxBufferedBytes;
    private String schemaChangeProducerId;
    private long legacyBaselineSequence;
    private String legacyLastEmittedSchemaChangeId;
    private final SchemaChangeBehavior schemaChangeBehavior;
    private transient Map<String, TablePendingState> tableStates;
    private transient volatile int pendingSchemaChanges;
    private transient volatile int totalPendingRecords;
    private transient volatile long pendingBytes;
    private transient volatile long lastSchemaChangeApplyLatencyMs = -1L;
    private volatile boolean schemaChangePending = false;

    protected volatile long lastCheckpointCompletedMs = -1L;
    private transient ListState<SchemaEvolutionProtocolState> schemaEvolutionProtocolState;

    // Legacy state descriptors are retained only for reading savepoints written before
    // schemaEvolutionProtocolState existed. New snapshots write only schemaEvolutionProtocolState
    // and clear these legacy states to avoid duplicating buffered records in checkpoints.
    private transient ListState<TableEventTimeEntry> lastProcessedEventTimesState;
    private transient ListState<Boolean> schemaChangePendingState;
    private transient ListState<BufferedRecordEntry> bufferedRecordsState;
    private transient ListState<Long> firstSeenCheckpointIdState;
    private transient ListState<String> schemaChangeProducerIdState;
    private transient ListState<Long> schemaChangeSequenceState;
    private transient ListState<String> lastEmittedSchemaChangeIdState;

    public SchemaOperator(String jobId, SupportSchemaEvolution source, Config pluginConfig) {
        this(jobId, source, pluginConfig, true);
    }

    public SchemaOperator(
            String jobId,
            SupportSchemaEvolution source,
            Config pluginConfig,
            boolean exactlyOnceMode) {
        this(jobId, source, pluginConfig, exactlyOnceMode, DEFAULT_CHECKPOINT_STALL_TIMEOUT_MS);
    }

    protected SchemaOperator(
            String jobId,
            SupportSchemaEvolution source,
            Config pluginConfig,
            boolean exactlyOnceMode,
            long checkpointStallTimeoutMs) {
        this.jobId = jobId;
        this.source = source;
        this.pluginConfig = pluginConfig;
        this.exactlyOnceMode = exactlyOnceMode;
        this.checkpointStallTimeoutMs = checkpointStallTimeoutMs;
        this.maxBufferedRecords = resolveBufferMaxRecords(pluginConfig, null);
        this.maxBufferedBytes = resolveBufferMaxBytes(pluginConfig, null);
        this.schemaChangeBehavior = SchemaChangePolicy.resolveBehavior(source);
    }

    /** Resolves the configured pending record buffer limit with fallback to environment config. */
    public static int resolveBufferMaxRecords(Config primaryConfig, Config fallbackConfig) {
        int value = SCHEMA_CHANGE_BUFFER_MAX_RECORDS.defaultValue();
        String key = SCHEMA_CHANGE_BUFFER_MAX_RECORDS.key();
        if (primaryConfig != null && primaryConfig.hasPath(key)) {
            value = primaryConfig.getInt(key);
        } else if (fallbackConfig != null && fallbackConfig.hasPath(key)) {
            value = fallbackConfig.getInt(key);
        }
        if (value <= 0) {
            throw new IllegalArgumentException(key + " must be greater than 0, but was " + value);
        }
        return value;
    }

    /** Resolves the configured pending byte buffer limit with fallback to environment config. */
    public static long resolveBufferMaxBytes(Config primaryConfig, Config fallbackConfig) {
        long value = SCHEMA_CHANGE_BUFFER_MAX_BYTES.defaultValue();
        String key = SCHEMA_CHANGE_BUFFER_MAX_BYTES.key();
        if (primaryConfig != null && primaryConfig.hasPath(key)) {
            value = primaryConfig.getLong(key);
        } else if (fallbackConfig != null && fallbackConfig.hasPath(key)) {
            value = fallbackConfig.getLong(key);
        }
        if (value <= 0L) {
            throw new IllegalArgumentException(key + " must be greater than 0, but was " + value);
        }
        return value;
    }

    @Override
    public void open() throws Exception {
        super.open();
        String flinkJobId = getRuntimeContext().getJobId().toString();
        if (!flinkJobId.equals(this.jobId)) {
            this.jobId = flinkJobId;
        }
        if (this.tableStates == null) {
            this.tableStates = new LinkedHashMap<>();
        }
        this.lastSchemaChangeApplyLatencyMs = -1L;

        FlinkMetricContext metricContext = new FlinkMetricContext(getRuntimeContext());
        metricContext.gauge(METRIC_PENDING_SCHEMA_CHANGES, () -> pendingSchemaChanges);
        metricContext.gauge(METRIC_PENDING_RECORDS, () -> totalPendingRecords);
        metricContext.gauge(METRIC_PENDING_BYTES, () -> pendingBytes);
        metricContext.gauge(METRIC_LAST_APPLY_LATENCY_MS, () -> lastSchemaChangeApplyLatencyMs);

        log.info(
                "SchemaOperator opened for job: {}, schemaChangePending: {}, pendingRecords: {}, "
                        + "maxBufferedRecords: {}, maxBufferedBytes: {}",
                this.jobId,
                this.schemaChangePending,
                this.totalPendingRecords,
                this.maxBufferedRecords,
                this.maxBufferedBytes);
    }

    @Override
    public void processElement(StreamRecord<SeaTunnelRow> streamRecord)
            throws InterruptedException {
        SeaTunnelRow element = streamRecord.getValue();

        if (!isSchemaEvolutionEnabled(pluginConfig)) {
            output.collect(streamRecord);
            return;
        }

        // detect schema change events
        Map<String, Object> options = element.getOptionsOrNull();
        if (SCHEMA_CHANGE_EVENT_TABLE_ID.equals(element.getTableId()) && options != null) {
            Object object = options.get(SchemaEvolutionControlMessage.SCHEMA_CHANGE_EVENT);
            if (object instanceof SchemaChangeEvent) {
                handleSchemaChangeDetected((SchemaChangeEvent) object);
                return;
            }
        }

        // while a schema change is pending for this table, buffer only this table's records
        String tableKey = resolveTableKey(element);
        TablePendingState tableState = tableStates.get(tableKey);
        if (tableState != null && tableState.hasPendingRecords()) {
            enqueueDataRecord(tableState, element, streamRecord.getTimestamp());
            return;
        }

        emitDataRecord(tableKey, element, streamRecord.getTimestamp(), tableState);
    }

    /**
     * Returns whether the Flink policy gate will drop {@code event} without enqueueing or failing.
     * Shared with {@code FlinkRowCollector} so source flow control stays aligned with operator
     * fencing.
     */
    public static boolean isDroppedByPolicy(
            SchemaChangeBehavior behavior,
            SchemaChangeEvent event,
            List<SchemaChangeType> supportedTypes) {
        if (event == null || !SchemaChangePolicy.isSafeToIgnore(event)) {
            return false;
        }
        if (SchemaChangePolicy.shouldIgnore(behavior, event)) {
            return true;
        }
        return behavior == SchemaChangeBehavior.EVOLVE
                && !SchemaChangePolicy.isSupported(event, supportedTypes);
    }

    private void handleSchemaChangeDetected(SchemaChangeEvent event) {
        try {
            SchemaChangePolicy.validateStrict(schemaChangeBehavior, event, jobId);
            SchemaChangePolicy.validateIgnore(schemaChangeBehavior, event, jobId);
            List<SchemaChangeType> supportedTypes = source.supports();
            if (isDroppedByPolicy(schemaChangeBehavior, event, supportedTypes)) {
                log.info(
                        "Drop schema change event {} for table {} at the Flink policy gate "
                                + "(behavior={}).",
                        event.getEventType(),
                        event.tableIdentifier(),
                        schemaChangeBehavior);
                return;
            }
            SchemaChangePolicy.validateSupported(event, supportedTypes, jobId);
        } catch (SchemaChangePolicyException e) {
            throw new SuppressRestartsException(e);
        }

        if (event instanceof TableEvent) {
            event.setJobId(jobId);
        }

        log.info(
                "Schema change detected for table {} (epoch {}). "
                        + "Deferring until next checkpoint completes to avoid XA/MDL deadlock.",
                event.tableIdentifier(),
                event.getCreatedTime());

        enqueueSchemaChange(event);
        schemaChangePending = true;
        scheduleFallbackTimer();
    }

    private void enqueueSchemaChange(SchemaChangeEvent event) {
        long eventBytes = estimateSchemaChangeBytes(event);
        ensurePendingCapacity(eventBytes, event.tableIdentifier());
        TablePendingState tableState =
                tableStates.computeIfAbsent(resolveTableKey(event), key -> new TablePendingState());
        tableState.pendingQueue.add(BufferedRecord.schemaChange(event));
        pendingSchemaChanges++;
        totalPendingRecords++;
        pendingBytes += eventBytes;
    }

    private void enqueueDataRecord(TablePendingState tableState, SeaTunnelRow row, long timestamp) {
        long rowBytes = estimateRowBytes(row);
        ensurePendingCapacity(rowBytes, getPendingSchemaTableIdentifier(tableState));
        tableState.pendingQueue.add(BufferedRecord.data(row, timestamp));
        totalPendingRecords++;
        pendingBytes += rowBytes;
    }

    private void ensurePendingCapacity(long recordBytes, TableIdentifier tableIdentifier) {
        if (totalPendingRecords >= maxBufferedRecords
                || pendingBytes + recordBytes > maxBufferedBytes) {
            throw new SchemaEvolutionException(
                    SchemaEvolutionErrorCode.SCHEMA_EVENT_PROCESSING_FAILED,
                    String.format(
                            "Pending schema buffer overflow (records=%d/%d, bytes=%d/%d). "
                                    + "Failing fast to avoid dropping schema change control events. "
                                    + "Increase %s / %s or shorten the checkpoint interval.",
                            totalPendingRecords,
                            maxBufferedRecords,
                            pendingBytes + recordBytes,
                            maxBufferedBytes,
                            SCHEMA_CHANGE_BUFFER_MAX_RECORDS.key(),
                            SCHEMA_CHANGE_BUFFER_MAX_BYTES.key()),
                    tableIdentifier,
                    jobId);
        }
    }

    private static long estimateRowBytes(SeaTunnelRow row) {
        return Math.max(MIN_ESTIMATED_RECORD_BYTES, row.getBytesSize());
    }

    private static long estimateSchemaChangeBytes(SchemaChangeEvent event) {
        return Math.max(MIN_ESTIMATED_RECORD_BYTES, event.toString().length() * 2L);
    }

    private static long estimateBufferedRecordBytes(BufferedRecord record) {
        return record.isSchemaChange
                ? estimateSchemaChangeBytes(record.schemaEvent)
                : estimateRowBytes(record.row);
    }

    private BufferedRecord pollPendingRecord(TablePendingState tableState) {
        BufferedRecord record = tableState.pendingQueue.poll();
        if (record != null) {
            if (record.isSchemaChange) {
                pendingSchemaChanges = Math.max(0, pendingSchemaChanges - 1);
            }
            totalPendingRecords = Math.max(0, totalPendingRecords - 1);
            pendingBytes = Math.max(0L, pendingBytes - estimateBufferedRecordBytes(record));
            schemaChangePending = totalPendingRecords > 0;
        }
        return record;
    }

    private TableIdentifier getPendingSchemaTableIdentifier(TablePendingState tableState) {
        for (BufferedRecord record : tableState.pendingQueue) {
            if (record.isSchemaChange && record.schemaEvent != null) {
                return record.schemaEvent.tableIdentifier();
            }
        }
        return null;
    }

    private static String resolveTableKey(SchemaChangeEvent event) {
        if (event.tablePath() != null) {
            return event.tablePath().toString();
        }
        if (event.tableIdentifier() != null) {
            return event.tableIdentifier().toTablePath().toString();
        }
        return DEFAULT_TABLE_KEY;
    }

    private static String resolveTableKey(SeaTunnelRow row) {
        if (row.getTableId() == null || row.getTableId().isEmpty()) {
            return DEFAULT_TABLE_KEY;
        }
        return row.getTableId();
    }

    /**
     * Called by Flink after a checkpoint succeeds. Each table with a pending DDL independently
     * waits for an extra completed checkpoint round to ensure safety:
     *
     * <ul>
     *   <li>First time seeing the DDL for a table: record that table's {@code
     *       firstSeenCheckpointId} but do NOT emit the DDL yet. At this point the {@code
     *       FlinkGlobalCommitter} may still be running {@code XA COMMIT} for this checkpoint's
     *       prepared transactions, holding MDL locks on the sink table.
     *   <li>{@code checkpointId >= firstSeenCheckpointId + CHECKPOINT_WAIT_ROUNDS}: the XA COMMIT
     *       from the earlier checkpoint cycle has had an extra checkpoint round to complete, so it
     *       is now safe to emit the DDL for that table.
     * </ul>
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        super.notifyCheckpointComplete(checkpointId);
        lastCheckpointCompletedMs = System.currentTimeMillis();

        if (!schemaChangePending) {
            return;
        }

        for (Map.Entry<String, TablePendingState> entry : tableStates.entrySet()) {
            String tableKey = entry.getKey();
            TablePendingState tableState = entry.getValue();
            if (!tableState.hasPendingRecords()) {
                continue;
            }

            BufferedRecord head = advancePastDataRecords(tableKey, tableState);
            if (head == null) {
                continue;
            }

            if (tableState.fenceSnapshotCheckpointId < 0
                    || checkpointId < tableState.fenceSnapshotCheckpointId) {
                log.debug(
                        "Checkpoint {} completed before DDL for table {} (epoch {}) was captured "
                                + "in a checkpoint snapshot (fenceSnapshotCheckpointId={}). "
                                + "Ignoring stale checkpoint completion.",
                        checkpointId,
                        head.schemaEvent.tableIdentifier(),
                        head.schemaEvent.getCreatedTime(),
                        tableState.fenceSnapshotCheckpointId);
                continue;
            }

            // first time seeing this DDL complete after its snapshot — record the checkpoint id
            if (tableState.firstSeenCheckpointId < 0) {
                tableState.firstSeenCheckpointId = checkpointId;
                log.info(
                        "Checkpoint {} completed. DDL for table {} (epoch {}) first seen. "
                                + "Waiting {} more checkpoint round(s) for XA COMMIT to finish.",
                        checkpointId,
                        head.schemaEvent.tableIdentifier(),
                        head.schemaEvent.getCreatedTime(),
                        CHECKPOINT_WAIT_ROUNDS);
                continue;
            }

            if (checkpointId < tableState.firstSeenCheckpointId + CHECKPOINT_WAIT_ROUNDS) {
                log.info(
                        "Checkpoint {} completed. Still waiting for DDL on table {} (epoch {}). "
                                + "Need checkpoint >= {} (first seen at {}, wait rounds = {}).",
                        checkpointId,
                        head.schemaEvent.tableIdentifier(),
                        head.schemaEvent.getCreatedTime(),
                        tableState.firstSeenCheckpointId + CHECKPOINT_WAIT_ROUNDS,
                        tableState.firstSeenCheckpointId,
                        CHECKPOINT_WAIT_ROUNDS);
                continue;
            }

            long waitedSince = tableState.firstSeenCheckpointId;
            SchemaChangeEvent event = head.schemaEvent;
            TableIdentifier tableId = event.tableIdentifier();
            long eventTime = event.getCreatedTime();

            log.info(
                    "Checkpoint {} completed (waited since checkpoint {}). "
                            + "Applying deferred schema change for table {} (epoch {}).",
                    checkpointId,
                    waitedSince,
                    tableId,
                    eventTime);

            applyNextPendingSchemaChange(tableKey, tableState);
        }

        schemaChangePending = totalPendingRecords > 0;
    }

    /**
     * Handles a checkpoint-stall fallback on the task thread. Must be called from the Flink task
     * thread (e.g. via {@code ProcessingTimeService.registerTimer} callback) to keep {@code
     * output.collect} and operator state accesses thread-safe.
     *
     * <p>Exactly-once mode never uses elapsed wall-clock time as proof that an asynchronous sink
     * commit finished. If the second checkpoint cannot complete, the task fails so recovery can
     * retry from Flink-managed state. At-least-once mode may use the timer after the first
     * completed checkpoint because it does not promise the XA commit fence.
     */
    protected void handleFallbackTimerOnTaskThread() throws InterruptedException {
        if (!schemaChangePending) {
            return;
        }

        if (lastCheckpointCompletedMs > 0
                && System.currentTimeMillis() - lastCheckpointCompletedMs
                        < checkpointStallTimeoutMs) {
            scheduleFallbackTimer();
            return;
        }

        boolean needsReschedule = false;
        for (Map.Entry<String, TablePendingState> entry : tableStates.entrySet()) {
            String tableKey = entry.getKey();
            TablePendingState tableState = entry.getValue();
            if (!tableState.hasPendingRecords()) {
                continue;
            }

            BufferedRecord head = advancePastDataRecords(tableKey, tableState);
            if (head == null) {
                continue;
            }

            if (tableState.firstSeenCheckpointId < 0) {
                log.info(
                        "Fallback timer fired but no checkpoint has completed after schema event "
                                + "for table {} (epoch {}). Rescheduling fallback to preserve "
                                + "checkpoint-completion safety fence.",
                        head.schemaEvent.tableIdentifier(),
                        head.schemaEvent.getCreatedTime());
                needsReschedule = true;
                continue;
            }

            if (exactlyOnceMode) {
                throw new SchemaEvolutionException(
                        SchemaEvolutionErrorCode.SCHEMA_EVENT_PROCESSING_FAILED,
                        String.format(
                                "Checkpoint progress stalled after checkpoint %d while waiting for "
                                        + "the second completed checkpoint before applying schema "
                                        + "change epoch %d. Failing the task because exactly-once "
                                        + "schema evolution cannot infer XA commit completion from "
                                        + "elapsed time.",
                                tableState.firstSeenCheckpointId,
                                head.schemaEvent.getCreatedTime()),
                        head.schemaEvent.tableIdentifier(),
                        jobId);
            }

            log.warn(
                    "Checkpoint stall detected after first post-DDL checkpoint {}. "
                            + "Applying deferred DDL for table {} (epoch {}) via the at-least-once "
                            + "fallback timer.",
                    tableState.firstSeenCheckpointId,
                    head.schemaEvent.tableIdentifier(),
                    head.schemaEvent.getCreatedTime());

            applyNextPendingSchemaChange(tableKey, tableState);
            if (tableState.hasPendingRecords()) {
                needsReschedule = true;
            }
        }

        schemaChangePending = totalPendingRecords > 0;
        if (needsReschedule && schemaChangePending) {
            scheduleFallbackTimer();
        }
    }

    /**
     * Schedules a fallback timer that will call {@link #handleFallbackTimerOnTaskThread()} if
     * checkpoints stall before the pending schema change can be applied or failed safely.
     *
     * <p>The base implementation is a no-op: version-specific subclasses (e.g. {@code
     * SchemaOperator13}) override this to register a timer via {@code ProcessingTimeService},
     * keeping the common module free of version-specific timer infrastructure and reflection.
     */
    protected void scheduleFallbackTimer() {
        // no-op by default; overridden in version-specific subclasses
    }

    private BufferedRecord advancePastDataRecords(String tableKey, TablePendingState tableState) {
        BufferedRecord head = tableState.pendingQueue.peek();
        while (head != null && !head.isSchemaChange) {
            emitDataRecord(tableKey, head.row, head.timestamp, tableState);
            pollPendingRecord(tableState);
            head = tableState.pendingQueue.peek();
        }
        if (head == null) {
            tableState.firstSeenCheckpointId = -1L;
            tableState.fenceSnapshotCheckpointId = -1L;
        }
        return head;
    }

    private void applyNextPendingSchemaChange(String tableKey, TablePendingState tableState)
            throws InterruptedException {
        BufferedRecord head = tableState.pendingQueue.peek();
        if (head == null || !head.isSchemaChange) {
            return;
        }

        SchemaChangeEvent event = head.schemaEvent;
        TableIdentifier tableId = event.tableIdentifier();
        long eventTime = event.getCreatedTime();

        if (event instanceof RestoreTableSchemaEvent) {
            tableState.needsRuntimeSchemaRestore = false;
        } else {
            emitRuntimeSchemaRestoreIfNeeded(tableKey, tableState);
        }

        String schemaChangeId = nextTableSchemaChangeId(tableKey, tableState);
        sendSchemaChangeEventToDownstream(event, schemaChangeId);
        lastSchemaChangeApplyLatencyMs =
                Math.max(0L, System.currentTimeMillis() - head.enqueuedAtMs);
        tableState.lastEmittedSchemaChangeId = schemaChangeId;
        if (event.getChangeAfter() != null) {
            tableState.lastEmittedSchema = event.getChangeAfter().copy();
        }
        pollPendingRecord(tableState);
        tableState.firstSeenCheckpointId = -1L;
        tableState.fenceSnapshotCheckpointId = -1L;

        drainDataUntilNextSchemaChange(tableKey, tableState);

        log.info(
                "Schema change for table {} (epoch {}) processing complete. tablePending remaining: {}, totalPending: {}",
                tableId,
                eventTime,
                tableState.pendingQueue.size(),
                totalPendingRecords);
    }

    private void drainDataUntilNextSchemaChange(String tableKey, TablePendingState tableState) {
        int released = 0;
        while (!tableState.pendingQueue.isEmpty()) {
            BufferedRecord record = tableState.pendingQueue.peek();
            if (record.isSchemaChange) {
                // another DDL for this table will stop here, wait for next checkpoint cycle
                log.info(
                        "Released {} buffered data records. Another schema change pending, "
                                + "waiting for next checkpoint.",
                        released);
                scheduleFallbackTimer();
                return;
            }
            pollPendingRecord(tableState);
            emitDataRecord(tableKey, record.row, record.timestamp, tableState);
            released++;
        }

        log.info("Released {} buffered data records. Normal data flow resumed.", released);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);

        long checkpointId = context.getCheckpointId();
        Map<String, TableProtocolState> persistedTableStates = new LinkedHashMap<>();
        for (Map.Entry<String, TablePendingState> entry : tableStates.entrySet()) {
            TablePendingState tableState = entry.getValue();
            if (tableState.hasPendingRecords() && tableState.fenceSnapshotCheckpointId < 0) {
                tableState.fenceSnapshotCheckpointId = checkpointId;
            }
            if (tableState.pendingQueue.isEmpty()
                    && tableState.schemaChangeSequence <= 0
                    && tableState.lastEmittedSchemaChangeId == null
                    && tableState.lastEmittedSchema == null) {
                continue;
            }
            List<BufferedRecordEntry> tableBufferedRecords =
                    new ArrayList<>(tableState.pendingQueue.size());
            for (BufferedRecord record : tableState.pendingQueue) {
                tableBufferedRecords.add(
                        new BufferedRecordEntry(
                                record.isSchemaChange,
                                record.row,
                                record.timestamp,
                                record.schemaEvent));
            }
            persistedTableStates.put(
                    entry.getKey(),
                    new TableProtocolState(
                            tableBufferedRecords,
                            tableState.schemaChangeSequence,
                            tableState.lastEmittedSchemaChangeId,
                            tableState.lastEmittedSchema));
        }

        // Flink redistributes each operator ListState independently during rescale. Persist only
        // subtasks that hold protocol history so the single active incremental producer stays
        // aligned with the single incremental source split across rescale recovery, and clear
        // legacy states to avoid duplicating buffered records in checkpoints.
        schemaEvolutionProtocolState.clear();
        SchemaEvolutionProtocolState protocolState =
                new SchemaEvolutionProtocolState(
                        schemaChangePending,
                        Collections.emptyList(),
                        -1L,
                        schemaChangeProducerId,
                        legacyBaselineSequence,
                        legacyLastEmittedSchemaChangeId,
                        persistedTableStates);
        if (protocolState.hasProtocolHistory()) {
            schemaEvolutionProtocolState.add(protocolState);
        }

        lastProcessedEventTimesState.clear();
        schemaChangePendingState.clear();
        firstSeenCheckpointIdState.clear();
        schemaChangeProducerIdState.clear();
        schemaChangeSequenceState.clear();
        lastEmittedSchemaChangeIdState.clear();
        bufferedRecordsState.clear();

        log.debug(
                "State snapshot for checkpoint {}: pending={}, tables={}, pendingRecords={}, pendingBytes={}",
                context.getCheckpointId(),
                schemaChangePending,
                persistedTableStates.size(),
                totalPendingRecords,
                pendingBytes);
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        if (this.tableStates == null) {
            this.tableStates = new LinkedHashMap<>();
        }

        ListStateDescriptor<TableEventTimeEntry> eventTimeDescriptor =
                new ListStateDescriptor<>(
                        "lastProcessedEventTimeByTable", TableEventTimeEntry.class);
        ListStateDescriptor<SchemaEvolutionProtocolState> protocolStateDescriptor =
                new ListStateDescriptor<>(
                        "schemaEvolutionProtocolState", SchemaEvolutionProtocolState.class);
        ListStateDescriptor<Boolean> pendingDescriptor =
                new ListStateDescriptor<>("schemaChangePending", Boolean.class);
        ListStateDescriptor<BufferedRecordEntry> bufferedDescriptor =
                new ListStateDescriptor<>("bufferedRecords", BufferedRecordEntry.class);
        ListStateDescriptor<Long> firstSeenCkptDescriptor =
                new ListStateDescriptor<>("firstSeenCheckpointId", Long.class);
        ListStateDescriptor<String> producerIdDescriptor =
                new ListStateDescriptor<>("schemaChangeProducerId", String.class);
        ListStateDescriptor<Long> sequenceDescriptor =
                new ListStateDescriptor<>("schemaChangeSequence", Long.class);
        ListStateDescriptor<String> lastEmittedSchemaChangeIdDescriptor =
                new ListStateDescriptor<>("lastEmittedSchemaChangeId", String.class);

        this.schemaEvolutionProtocolState =
                context.getOperatorStateStore().getListState(protocolStateDescriptor);
        this.lastProcessedEventTimesState =
                context.getOperatorStateStore().getListState(eventTimeDescriptor);
        this.schemaChangePendingState =
                context.getOperatorStateStore().getListState(pendingDescriptor);
        this.bufferedRecordsState =
                context.getOperatorStateStore().getListState(bufferedDescriptor);
        this.firstSeenCheckpointIdState =
                context.getOperatorStateStore().getListState(firstSeenCkptDescriptor);
        this.schemaChangeProducerIdState =
                context.getOperatorStateStore().getListState(producerIdDescriptor);
        this.schemaChangeSequenceState =
                context.getOperatorStateStore().getListState(sequenceDescriptor);
        this.lastEmittedSchemaChangeIdState =
                context.getOperatorStateStore().getListState(lastEmittedSchemaChangeIdDescriptor);

        if (context.isRestored()) {
            List<SchemaEvolutionProtocolState> restoredProtocolStates = new ArrayList<>();
            for (SchemaEvolutionProtocolState protocolState : schemaEvolutionProtocolState.get()) {
                restoredProtocolStates.add(protocolState);
            }
            if (!restoredProtocolStates.isEmpty()) {
                restoreAtomicProtocolState(selectProtocolState(restoredProtocolStates));
            } else {
                restoreLegacyProtocolState();
            }
        }
        if (schemaChangeProducerId == null) {
            schemaChangeProducerId = UUID.randomUUID().toString();
        }
    }

    private SchemaEvolutionProtocolState selectProtocolState(
            List<SchemaEvolutionProtocolState> restoredStates) {
        SchemaEvolutionProtocolState activeState = null;
        for (SchemaEvolutionProtocolState state : restoredStates) {
            if (!state.hasProtocolHistory()) {
                continue;
            }
            if (activeState != null) {
                throw new IllegalStateException(
                        "Multiple active schema-evolution protocol states were assigned to one "
                                + "operator while incremental.parallelism=1. Refusing to merge "
                                + "different producers because that would break DDL/DML ordering.");
            }
            activeState = state;
        }
        return activeState != null ? activeState : restoredStates.get(0);
    }

    private void restoreAtomicProtocolState(SchemaEvolutionProtocolState state) {
        this.schemaChangeProducerId = state.schemaChangeProducerId;
        this.legacyBaselineSequence = state.schemaChangeSequence;
        this.legacyLastEmittedSchemaChangeId = state.lastEmittedSchemaChangeId;
        if (state.tableProtocolStates != null) {
            for (Map.Entry<String, TableProtocolState> entry :
                    state.tableProtocolStates.entrySet()) {
                TableProtocolState persisted = entry.getValue();
                if (persisted == null) {
                    continue;
                }
                TablePendingState tableState =
                        tableStates.computeIfAbsent(entry.getKey(), key -> new TablePendingState());
                tableState.schemaChangeSequence = persisted.schemaChangeSequence;
                tableState.lastEmittedSchemaChangeId = persisted.lastEmittedSchemaChangeId;
                tableState.lastEmittedSchema = persisted.lastEmittedSchema;
                tableState.needsRuntimeSchemaRestore = persisted.lastEmittedSchema != null;
                // A checkpoint completed before the failure cannot fence a sink transaction
                // restored from that checkpoint. Wait for a fresh post-restore snapshot and two
                // completed checkpoints.
                tableState.firstSeenCheckpointId = -1L;
                tableState.fenceSnapshotCheckpointId = -1L;
                restoreTableBufferedRecords(tableState, persisted.bufferedRecords);
            }
        } else {
            restoreLegacyBufferedRecords(state.bufferedRecords);
        }
        this.schemaChangePending = totalPendingRecords > 0;
        log.info(
                "Atomic protocol state restored: pending={}, producerId={}, legacyBaselineSeq={}, "
                        + "tables={}, pendingRecords={}, pendingBytes={}",
                schemaChangePending,
                schemaChangeProducerId,
                legacyBaselineSequence,
                tableStates.size(),
                totalPendingRecords,
                pendingBytes);
    }

    private void restoreLegacyProtocolState() throws Exception {
        String legacyProducerId = null;
        long pairedSequence = -1L;
        for (String producerState : schemaChangeProducerIdState.get()) {
            String producerId = SchemaEvolutionControlMessage.schemaChangeProducerId(producerState);
            long sequence = SchemaEvolutionControlMessage.schemaChangeSequence(producerState);
            if (producerId != null && sequence >= 0 && sequence > pairedSequence) {
                this.schemaChangeProducerId = producerId;
                this.legacyBaselineSequence = sequence;
                pairedSequence = sequence;
            } else if (producerId == null && legacyProducerId == null) {
                legacyProducerId = producerState;
            }
        }
        long legacySequence = 0L;
        for (Long sequence : schemaChangeSequenceState.get()) {
            legacySequence = Math.max(legacySequence, sequence);
        }
        if (pairedSequence < 0 && legacyProducerId != null) {
            this.schemaChangeProducerId = legacyProducerId;
            this.legacyBaselineSequence = legacySequence;
        }
        long lastEmittedSequence = -1L;
        for (String schemaChangeId : lastEmittedSchemaChangeIdState.get()) {
            long sequence = SchemaEvolutionControlMessage.schemaChangeSequence(schemaChangeId);
            if (sequence > lastEmittedSequence) {
                this.legacyLastEmittedSchemaChangeId = schemaChangeId;
                lastEmittedSequence = sequence;
            }
        }
        List<BufferedRecordEntry> legacyBufferedRecords = new ArrayList<>();
        for (BufferedRecordEntry entry : bufferedRecordsState.get()) {
            legacyBufferedRecords.add(entry);
        }
        restoreLegacyBufferedRecords(legacyBufferedRecords);
        this.schemaChangePending = totalPendingRecords > 0;
        log.info(
                "Legacy state restored: pending={}, producerId={}, legacyBaselineSeq={}, "
                        + "tables={}, pendingRecords={}, pendingBytes={}",
                schemaChangePending,
                schemaChangeProducerId,
                legacyBaselineSequence,
                tableStates.size(),
                totalPendingRecords,
                pendingBytes);
    }

    private void restoreTableBufferedRecords(
            TablePendingState tableState, List<BufferedRecordEntry> bufferedRecords) {
        if (bufferedRecords == null) {
            return;
        }
        for (BufferedRecordEntry entry : bufferedRecords) {
            BufferedRecord record =
                    entry.isSchemaChange
                            ? BufferedRecord.schemaChange(entry.schemaEvent)
                            : BufferedRecord.data(entry.row, entry.timestamp);
            tableState.pendingQueue.add(record);
            if (record.isSchemaChange) {
                pendingSchemaChanges++;
            }
            totalPendingRecords++;
            pendingBytes += estimateBufferedRecordBytes(record);
        }
    }

    private void restoreLegacyBufferedRecords(List<BufferedRecordEntry> bufferedRecords) {
        if (bufferedRecords == null) {
            return;
        }
        for (BufferedRecordEntry entry : bufferedRecords) {
            String tableKey =
                    entry.isSchemaChange
                            ? resolveTableKey(entry.schemaEvent)
                            : resolveTableKey(entry.row);
            TablePendingState tableState =
                    tableStates.computeIfAbsent(tableKey, key -> new TablePendingState());
            tableState.firstSeenCheckpointId = -1L;
            tableState.fenceSnapshotCheckpointId = -1L;
            BufferedRecord record =
                    entry.isSchemaChange
                            ? BufferedRecord.schemaChange(entry.schemaEvent)
                            : BufferedRecord.data(entry.row, entry.timestamp);
            tableState.pendingQueue.add(record);
            if (record.isSchemaChange) {
                pendingSchemaChanges++;
            }
            totalPendingRecords++;
            pendingBytes += estimateBufferedRecordBytes(record);
        }
    }

    private boolean isSchemaEvolutionEnabled(Config config) {
        return config.hasPath(SCHEMA_CHANGES_ENABLED_KEY)
                && config.getBoolean(SCHEMA_CHANGES_ENABLED_KEY);
    }

    private void sendSchemaChangeEventToDownstream(
            SchemaChangeEvent schemaChangeEvent, String schemaChangeId) {
        log.info(
                "Emitting SchemaChangeEvent to downstream for table: {}",
                schemaChangeEvent.tableIdentifier());
        SeaTunnelRow broadcastRow = new SeaTunnelRow(0);
        Map<String, Object> options = new HashMap<>();
        options.put(SchemaEvolutionControlMessage.SCHEMA_CHANGE_BROADCAST, schemaChangeEvent);
        options.put(SchemaEvolutionControlMessage.SCHEMA_CHANGE_ID, schemaChangeId);
        broadcastRow.setOptions(options);
        output.collect(new StreamRecord<>(broadcastRow));
    }

    private String nextTableSchemaChangeId(String tableKey, TablePendingState tableState) {
        long nextSequence = tableState.schemaChangeSequence + 1;
        tableState.schemaChangeSequence = nextSequence;
        String tableProducerId =
                SchemaEvolutionControlMessage.tableScopedProducerId(
                        schemaChangeProducerId, tableKey);
        return SchemaEvolutionControlMessage.schemaChangeId(tableProducerId, nextSequence);
    }

    private void emitRuntimeSchemaRestoreIfNeeded(String tableKey, TablePendingState tableState) {
        if (tableState == null || !tableState.needsRuntimeSchemaRestore) {
            return;
        }
        tableState.needsRuntimeSchemaRestore = false;
        if (tableState.lastEmittedSchema == null) {
            return;
        }
        RestoreTableSchemaEvent restoreEvent =
                new RestoreTableSchemaEvent(tableState.lastEmittedSchema.copy());
        restoreEvent.setJobId(jobId);
        String restoreChangeId = nextTableSchemaChangeId(tableKey, tableState);
        sendSchemaChangeEventToDownstream(restoreEvent, restoreChangeId);
        tableState.lastEmittedSchemaChangeId = restoreChangeId;
    }

    private void emitDataRecord(
            String tableKey, SeaTunnelRow row, long timestamp, TablePendingState tableState) {
        emitRuntimeSchemaRestoreIfNeeded(tableKey, tableState);
        String requiredSchemaChangeId =
                tableState != null && tableState.lastEmittedSchemaChangeId != null
                        ? tableState.lastEmittedSchemaChangeId
                        : legacyLastEmittedSchemaChangeId;
        SchemaEvolutionControlMessage.requireSchemaChange(row, requiredSchemaChangeId);
        output.collect(new StreamRecord<>(row, timestamp));
    }

    static class TablePendingState {
        final Queue<BufferedRecord> pendingQueue = new ArrayDeque<>();
        long fenceSnapshotCheckpointId = -1L;
        long firstSeenCheckpointId = -1L;
        long schemaChangeSequence = 0L;
        String lastEmittedSchemaChangeId = null;
        CatalogTable lastEmittedSchema = null;
        boolean needsRuntimeSchemaRestore = false;

        boolean hasPendingRecords() {
            return !pendingQueue.isEmpty();
        }
    }

    static class BufferedRecord {
        final boolean isSchemaChange;
        final SeaTunnelRow row;
        final long timestamp;
        final SchemaChangeEvent schemaEvent;
        final long enqueuedAtMs;

        private BufferedRecord(
                boolean isSchemaChange,
                SeaTunnelRow row,
                long timestamp,
                SchemaChangeEvent schemaEvent,
                long enqueuedAtMs) {
            this.isSchemaChange = isSchemaChange;
            this.row = row;
            this.timestamp = timestamp;
            this.schemaEvent = schemaEvent;
            this.enqueuedAtMs = enqueuedAtMs;
        }

        static BufferedRecord data(SeaTunnelRow row, long timestamp) {
            return new BufferedRecord(false, row, timestamp, null, 0L);
        }

        static BufferedRecord schemaChange(SchemaChangeEvent event) {
            return new BufferedRecord(true, null, 0L, event, System.currentTimeMillis());
        }
    }

    @Setter
    @Getter
    public static class TableEventTimeEntry implements Serializable {
        private static final long serialVersionUID = 1L;
        private TableIdentifier tableId;
        private long eventTime;

        public TableEventTimeEntry() {}

        public TableEventTimeEntry(TableIdentifier tableId, long eventTime) {
            this.tableId = tableId;
            this.eventTime = eventTime;
        }
    }

    @Setter
    @Getter
    public static class BufferedRecordEntry implements Serializable {
        private static final long serialVersionUID = 1L;
        private boolean isSchemaChange;
        private SeaTunnelRow row;
        private long timestamp;
        private SchemaChangeEvent schemaEvent;

        public BufferedRecordEntry() {}

        public BufferedRecordEntry(
                boolean isSchemaChange,
                SeaTunnelRow row,
                long timestamp,
                SchemaChangeEvent schemaEvent) {
            this.isSchemaChange = isSchemaChange;
            this.row = row;
            this.timestamp = timestamp;
            this.schemaEvent = schemaEvent;
        }
    }

    /** Serializable per-table schema protocol state persisted inside the atomic snapshot. */
    @Setter
    @Getter
    public static class TableProtocolState implements Serializable {
        private static final long serialVersionUID = 1L;
        /** Deferred DDL and data records queued for this table in arrival order */
        private List<BufferedRecordEntry> bufferedRecords;
        /** Last emitted per-table schema change sequence, 0 before any table-scoped DDL */
        private long schemaChangeSequence;
        /** Most recent table-scoped schema change ID emitted for this table, or null if none */
        private String lastEmittedSchemaChangeId;
        /** Most recent emitted table schema for refreshing stateless transforms after restore */
        private CatalogTable lastEmittedSchema;

        public TableProtocolState() {}

        public TableProtocolState(
                List<BufferedRecordEntry> bufferedRecords,
                long schemaChangeSequence,
                String lastEmittedSchemaChangeId) {
            this(bufferedRecords, schemaChangeSequence, lastEmittedSchemaChangeId, null);
        }

        public TableProtocolState(
                List<BufferedRecordEntry> bufferedRecords,
                long schemaChangeSequence,
                String lastEmittedSchemaChangeId,
                CatalogTable lastEmittedSchema) {
            this.bufferedRecords = bufferedRecords;
            this.schemaChangeSequence = schemaChangeSequence;
            this.lastEmittedSchemaChangeId = lastEmittedSchemaChangeId;
            this.lastEmittedSchema = lastEmittedSchema;
        }
    }

    /** Atomic snapshot of all state belonging to one source-side schema protocol producer. */
    @Setter
    @Getter
    public static class SchemaEvolutionProtocolState implements Serializable {
        private static final long serialVersionUID = 1L;
        private boolean schemaChangePending;
        private List<BufferedRecordEntry> bufferedRecords;
        private long firstSeenCheckpointId;
        private String schemaChangeProducerId;
        private long schemaChangeSequence;
        private String lastEmittedSchemaChangeId;
        private Map<String, TableProtocolState> tableProtocolStates;

        public SchemaEvolutionProtocolState() {}

        public SchemaEvolutionProtocolState(
                boolean schemaChangePending,
                List<BufferedRecordEntry> bufferedRecords,
                long firstSeenCheckpointId,
                String schemaChangeProducerId,
                long schemaChangeSequence,
                String lastEmittedSchemaChangeId) {
            this(
                    schemaChangePending,
                    bufferedRecords,
                    firstSeenCheckpointId,
                    schemaChangeProducerId,
                    schemaChangeSequence,
                    lastEmittedSchemaChangeId,
                    null);
        }

        public SchemaEvolutionProtocolState(
                boolean schemaChangePending,
                List<BufferedRecordEntry> bufferedRecords,
                long firstSeenCheckpointId,
                String schemaChangeProducerId,
                long schemaChangeSequence,
                String lastEmittedSchemaChangeId,
                Map<String, TableProtocolState> tableProtocolStates) {
            this.schemaChangePending = schemaChangePending;
            this.bufferedRecords = bufferedRecords;
            this.firstSeenCheckpointId = firstSeenCheckpointId;
            this.schemaChangeProducerId = schemaChangeProducerId;
            this.schemaChangeSequence = schemaChangeSequence;
            this.lastEmittedSchemaChangeId = lastEmittedSchemaChangeId;
            this.tableProtocolStates = tableProtocolStates;
        }

        private boolean hasProtocolHistory() {
            if (schemaChangePending
                    || (bufferedRecords != null && !bufferedRecords.isEmpty())
                    || schemaChangeSequence > 0
                    || lastEmittedSchemaChangeId != null) {
                return true;
            }
            if (tableProtocolStates != null) {
                for (TableProtocolState tableState : tableProtocolStates.values()) {
                    if (tableState != null
                            && ((tableState.bufferedRecords != null
                                            && !tableState.bufferedRecords.isEmpty())
                                    || tableState.schemaChangeSequence > 0
                                    || tableState.lastEmittedSchemaChangeId != null
                                    || tableState.lastEmittedSchema != null)) {
                        return true;
                    }
                }
            }
            return false;
        }
    }
}
