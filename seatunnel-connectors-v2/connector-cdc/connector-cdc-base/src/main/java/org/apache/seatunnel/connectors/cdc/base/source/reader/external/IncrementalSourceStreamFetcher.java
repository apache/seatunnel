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

package org.apache.seatunnel.connectors.cdc.base.source.reader.external;

import org.apache.seatunnel.shade.com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.connectors.cdc.base.schema.SchemaChangeResolver;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.split.CompletedSnapshotSplitInfo;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent;
import org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.data.Envelope;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.relational.TableId;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.getTableId;

/**
 * Fetcher to fetch data from table split, the split is the incremental split {@link
 * IncrementalSplit}.
 */
@Slf4j
public class IncrementalSourceStreamFetcher implements Fetcher<SourceRecords, SourceSplitBase> {
    private final FetchTask.Context taskContext;
    private final SchemaChangeResolver schemaChangeResolver;
    private final ExecutorService executorService;
    // has entered pure binlog mode
    private final Set<TableId> pureBinlogPhaseTables;
    private volatile ChangeEventQueue<DataChangeEvent> queue;
    private volatile Throwable readException;
    private volatile boolean taskStarted = false;
    // Set synchronously in submitTask(), before the fetch task is handed to the background
    // thread, and cleared in a finally block once execute() returns/throws. isFinished() must
    // not rely on polling streamFetchTask.isRunning() alone: that flag is owned by the fetch
    // task and is only flipped to true from inside its own execute() method, which the
    // (single-threaded) poller can observe as not-yet-run. Without this flag isFinished() could
    // report the split as finished before the fetch task ever ran, silently truncating the whole
    // incremental/bounded read (see bug-002/bug-008). Setting it inside the background thread's
    // lambda instead of synchronously in submitTask() re-opens this exact race.
    private volatile boolean executing = false;

    private FetchTask<SourceSplitBase> streamFetchTask;

    private IncrementalSplit currentIncrementalSplit;

    private Offset splitStartWatermark;

    // maximum watermark for each table
    private Map<TableId, Offset> maxSplitHighWatermarkMap;
    // actual maximum snapshot high watermark for each table (excluding restored table offsets)
    private Map<TableId, Offset> snapshotMaxHighWatermarkMap;
    // finished spilt info
    private Map<TableId, List<CompletedSnapshotSplitInfo>> finishedSplitsInfo;
    // offsets restored tables had already been read up to
    private Map<TableId, Offset> tableStartupOffsets;
    // exclusive boundaries for tables whose recovery offset came from an already emitted record
    private Map<TableId, Offset> emittedRecordBoundaries;
    // dialect transaction IDs (e.g. MySQL source.gtid) paired with emittedRecordBoundaries
    private Map<TableId, String> emittedRecordBoundaryTxIds;

    private static final long READER_CLOSE_TIMEOUT_SECONDS = 30L;

    public IncrementalSourceStreamFetcher(
            FetchTask.Context taskContext,
            int subTaskId,
            SchemaChangeResolver schemaChangeResolver) {
        this.taskContext = taskContext;
        this.schemaChangeResolver = schemaChangeResolver;
        ThreadFactory threadFactory =
                new ThreadFactoryBuilder().setNameFormat("debezium-reader-" + subTaskId).build();
        this.executorService = Executors.newSingleThreadExecutor(threadFactory);
        this.pureBinlogPhaseTables = new HashSet<>();
    }

    @Override
    public void submitTask(FetchTask<SourceSplitBase> fetchTask) {
        this.streamFetchTask = fetchTask;
        this.currentIncrementalSplit = fetchTask.getSplit().asIncrementalSplit();
        configureFilter();
        taskContext.configure(currentIncrementalSplit);
        this.queue = taskContext.getQueue();
        // Set synchronously, before the task is handed to the background thread, so there is no
        // window in which the (single-threaded) poller can observe taskStarted=true and
        // executing=false before the background thread has actually started running. Setting
        // this flag from inside the submitted lambda left a gap between "taskStarted = true" and
        // the next statement (a log call) that the poller reliably hit on every run.
        taskStarted = true;
        executing = true;
        executorService.submit(
                () -> {
                    try {
                        log.info(
                                "Start incremental read task for incremental split: {} exactly-once: {}",
                                currentIncrementalSplit,
                                taskContext.isExactlyOnce());
                        streamFetchTask.execute(taskContext);
                    } catch (Throwable e) {
                        log.error(
                                String.format(
                                        "Execute stream read task for incremental split %s fail",
                                        currentIncrementalSplit),
                                e);
                        readException = e;
                    } finally {
                        executing = false;
                    }
                });
    }

    @Override
    public boolean isFinished() {
        // Never report finished while the background thread is still inside
        // streamFetchTask.execute() -- streamFetchTask.isRunning() is owned by the fetch task
        // and may not have flipped to true yet even though we are already executing it.
        return taskStarted
                && !executing
                && (currentIncrementalSplit == null || !streamFetchTask.isRunning());
    }

    @Override
    public Iterator<SourceRecords> pollSplitRecords()
            throws InterruptedException, SeaTunnelException {
        checkReadException();

        // Capture completion status before polling the queue: if the background task finishes and
        // enqueues its final batch right after an empty poll, returning null immediately would
        // drop that final batch. Only signal completion when the task was already finished before
        // polling and the queue is drained.
        boolean boundedFinishedBeforePoll = isBoundedReadFinished();
        boolean queueDrained = true;
        Iterator<SourceRecords> sourceRecordsIterator = Collections.emptyIterator();
        if (streamFetchTask.isRunning() || boundedFinishedBeforePoll || isBoundedReadFinished()) {
            List<DataChangeEvent> batch = queue.poll();
            if (!batch.isEmpty()) {
                queueDrained = false;
                if (schemaChangeResolver != null) {
                    sourceRecordsIterator = splitSchemaChangeStream(batch);
                } else {
                    sourceRecordsIterator = splitNormalStream(batch);
                }
            }
        }

        // If the fetch task was already finished before polling and this is a bounded read
        // (stop.mode = "specific"), return null to signal split completion. For unbounded reads
        // (stop.mode = "never"), never return null even if the task is not running due to errors,
        // because that would incorrectly mark the job as FINISHED.
        if (boundedFinishedBeforePoll && queueDrained && !sourceRecordsIterator.hasNext()) {
            log.info("Bounded read completed, returning null to signal split completion");
            return null;
        }
        return sourceRecordsIterator;
    }

    private boolean isBoundedReadFinished() {
        return isFinished()
                && currentIncrementalSplit != null
                && currentIncrementalSplit.getStopOffset() != null
                && !currentIncrementalSplit.getStopOffset().isNeverStop();
    }

    private Iterator<SourceRecords> splitNormalStream(List<DataChangeEvent> batchEvents) {
        List<SourceRecord> sourceRecords = new ArrayList<>();
        for (DataChangeEvent event : batchEvents) {
            if (shouldEmit(event.getRecord())) {
                sourceRecords.add(event.getRecord());
            }
        }
        List<SourceRecords> sourceRecordsSet = new ArrayList<>();
        sourceRecordsSet.add(new SourceRecords(sourceRecords));
        return sourceRecordsSet.iterator();
    }

    /**
     * Split schema change stream.
     *
     * <p>For example 1:
     *
     * <p>Before event batch: [a, b, c, SchemaChangeEvent-1, SchemaChangeEvent-2, d, e]
     *
     * <p>After event batch: [a, b, c, checkpoint-before] [SchemaChangeEvent-1, SchemaChangeEvent-2,
     * checkpoint-after] [d, e]
     *
     * <p>For example 2:
     *
     * <p>Before event batch: [SchemaChangeEvent-1, SchemaChangeEvent-2, a, b, c, d, e]
     *
     * <p>After event batch: [checkpoint-before] [SchemaChangeEvent-1, SchemaChangeEvent-2,
     * checkpoint-after] [a, b, c, d, e]
     */
    Iterator<SourceRecords> splitSchemaChangeStream(List<DataChangeEvent> batchEvents) {
        return new SchemaChangeStreamSplitter().split(batchEvents);
    }

    private void checkReadException() {
        if (readException != null) {
            throw new SeaTunnelException(
                    String.format(
                            "Read split %s error due to %s.",
                            currentIncrementalSplit, readException.getMessage()),
                    readException);
        }
    }

    @Override
    public void close() {
        try {
            // 1. try close the split task
            if (streamFetchTask != null) {
                try {
                    streamFetchTask.shutdown();
                } catch (Exception e) {
                    log.error("Close stream split read task error", e);
                }
            }
            // 2. close the fetcher thread
            if (executorService != null) {
                executorService.shutdown();
                if (!executorService.awaitTermination(
                        READER_CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    log.warn(
                            "Failed to close the stream fetcher in {} seconds. Service will execute force close(ExecutorService.shutdownNow)",
                            READER_CLOSE_TIMEOUT_SECONDS);
                    executorService.shutdownNow();
                }
            }
        } catch (Exception e) {
            log.error("Close stream fetcher error", e);
        } finally {
            // 3. close the task context
            if (taskContext != null) {
                taskContext.close();
            }
        }
    }

    /** Returns the record should emit or not. */
    boolean shouldEmit(SourceRecord sourceRecord) {
        if (taskContext.isDataChangeRecord(sourceRecord)) {
            TableId tableId = getTableId(sourceRecord);
            // A table that already reached its pure binlog phase accepts every change record, so
            // the binlog offset is not needed for it. Checking the cached table set before
            // materializing the offset keeps the steady state of an incremental read from
            // building one offset map (plus its string values) per record just to discard it.
            if (isInPureBinlogPhase(tableId)) {
                return true;
            }
            Offset position = taskContext.getStreamOffset(sourceRecord);
            String currentRecordTxId = tryGetTransactionId(sourceRecord);
            Offset emittedBoundary =
                    emittedRecordBoundaries == null ? null : emittedRecordBoundaries.get(tableId);
            if (emittedBoundary != null) {
                String emittedBoundaryTxId =
                        emittedRecordBoundaryTxIds == null
                                ? null
                                : emittedRecordBoundaryTxIds.get(tableId);
                Optional<Boolean> atOrBeforeBoundary =
                        position.isAtOrBeforeEmittedRecord(
                                currentRecordTxId, emittedBoundary, emittedBoundaryTxId);
                if (atOrBeforeBoundary.isPresent()) {
                    if (atOrBeforeBoundary.get()) {
                        return false;
                    }
                    if (!taskContext.isExactlyOnce()) {
                        return true;
                    }
                    return passesSnapshotBoundary(
                            tableId, sourceRecord, position, currentRecordTxId, true);
                }
                // Exact record ordering could not be proven (e.g. missing transaction ID or
                // cross-server non-GTID stream): preserve the record conservatively without
                // entering pureBinlogPhaseTables so the exclusive boundary remains guarded.
                if (!taskContext.isExactlyOnce()) {
                    return true;
                }
                return passesSnapshotBoundary(
                        tableId, sourceRecord, position, currentRecordTxId, false);
            }
            Offset legacyBoundary =
                    tableStartupOffsets == null ? null : tableStartupOffsets.get(tableId);
            if (legacyBoundary != null
                    && position.isStrictlyBeforeLegacyBoundary(currentRecordTxId, legacyBoundary)) {
                return false;
            }
            if (!taskContext.isExactlyOnce()) {
                log.trace(
                        "The table {} is not support exactly-once, so ignore the watermark check",
                        tableId);
                Offset tableStartupOffset =
                        tableStartupOffsets == null ? null : tableStartupOffsets.get(tableId);
                Offset effectiveStartWatermark =
                        tableStartupOffset != null ? tableStartupOffset : splitStartWatermark;
                log.debug(
                        "Non-exactly-once boundary check: position={} vs effectiveStartWatermark={}",
                        position,
                        effectiveStartWatermark);
                return position.isAtOrAfter(effectiveStartWatermark);
            }
            // check whether the pure binlog mode has been entered
            if (hasEnterPureBinlogPhase(tableId, position, currentRecordTxId)) {
                return true;
            }
            // not enter pure binlog mode and need to check whether the current record meets the
            // emitting conditions.
            Offset tableStartupOffset = tableStartupOffsets.get(tableId);
            if (tableStartupOffset != null && position.isBefore(tableStartupOffset)) {
                return false;
            }
            if (finishedSplitsInfo.containsKey(tableId)) {
                for (CompletedSnapshotSplitInfo splitInfo : finishedSplitsInfo.get(tableId)) {
                    if (taskContext.isRecordBetween(
                                    sourceRecord,
                                    splitInfo.getSplitStart(),
                                    splitInfo.getSplitEnd())
                            && isAfterSnapshotHighWatermark(
                                    position,
                                    currentRecordTxId,
                                    splitInfo.getWatermark().getHighWatermark())) {
                        return true;
                    }
                }
            }
            return false;
        }
        return true;
    }

    private static String tryGetTransactionId(SourceRecord record) {
        if (!(record.value() instanceof Struct)) {
            return null;
        }
        Struct value = (Struct) record.value();
        if (value.schema() == null || value.schema().field(Envelope.FieldName.SOURCE) == null) {
            return null;
        }
        return SourceRecordUtils.getGtid(record);
    }

    /**
     * Returns whether the record's table already emits every change record in the current split, so
     * its offset does not have to be materialized for the split-start watermark comparison.
     *
     * <p>The phase set belongs to the submitted split, not to the reader across splits: {@code
     * configureFilter} clears it on every submission, including a restored split. A restored split
     * establishes its phase again from the restored offsets, which is why a record that is not yet
     * pure must still go through the offset comparison. Exactly-once is required; in at-least-once
     * mode every record is compared with the split start watermark.
     */
    private boolean isInPureBinlogPhase(TableId tableId) {
        return taskContext.isExactlyOnce() && pureBinlogPhaseTables.contains(tableId);
    }

    private boolean hasEnterPureBinlogPhase(
            TableId tableId, Offset position, String currentRecordTxId) {
        // only the table who captured snapshot splits need to filter
        if (pureBinlogPhaseTables.contains(tableId)) {
            return true;
        }
        // the existed tables those have finished snapshot reading
        if (maxSplitHighWatermarkMap.containsKey(tableId)) {
            Offset maxHighWatermark = maxSplitHighWatermarkMap.get(tableId);
            Offset snapshotMaxHighWatermark =
                    snapshotMaxHighWatermarkMap == null
                            ? null
                            : snapshotMaxHighWatermarkMap.get(tableId);
            boolean reached =
                    snapshotMaxHighWatermark != null
                                    && snapshotMaxHighWatermark.equals(maxHighWatermark)
                            ? isAtOrAfterSnapshotHighWatermark(
                                    position, currentRecordTxId, maxHighWatermark)
                            : position.isAtOrAfter(maxHighWatermark);
            if (reached) {
                pureBinlogPhaseTables.add(tableId);
                return true;
            }
        }
        return false;
    }

    private boolean passesSnapshotBoundary(
            TableId tableId,
            SourceRecord sourceRecord,
            Offset position,
            String currentRecordTxId,
            boolean allowEnterPurePhase) {
        Offset snapshotMaxHighWatermark =
                snapshotMaxHighWatermarkMap == null
                        ? null
                        : snapshotMaxHighWatermarkMap.get(tableId);
        if (snapshotMaxHighWatermark == null
                || isAtOrAfterSnapshotHighWatermark(
                        position, currentRecordTxId, snapshotMaxHighWatermark)) {
            if (allowEnterPurePhase) {
                pureBinlogPhaseTables.add(tableId);
            }
            return true;
        }
        if (finishedSplitsInfo.containsKey(tableId)) {
            for (CompletedSnapshotSplitInfo splitInfo : finishedSplitsInfo.get(tableId)) {
                if (taskContext.isRecordBetween(
                                sourceRecord, splitInfo.getSplitStart(), splitInfo.getSplitEnd())
                        && isAfterSnapshotHighWatermark(
                                position,
                                currentRecordTxId,
                                splitInfo.getWatermark().getHighWatermark())) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean isAfterSnapshotHighWatermark(
            Offset position, String currentRecordTxId, Offset highWatermark) {
        Optional<Boolean> afterWatermark =
                position.isAfterWatermark(currentRecordTxId, highWatermark);
        if (afterWatermark.isPresent()) {
            return afterWatermark.get();
        }
        return position.isAfter(highWatermark);
    }

    private static boolean isAtOrAfterSnapshotHighWatermark(
            Offset position, String currentRecordTxId, Offset highWatermark) {
        Optional<Boolean> afterWatermark =
                position.isAfterWatermark(currentRecordTxId, highWatermark);
        if (afterWatermark.isPresent()) {
            return afterWatermark.get();
        }
        return position.isAtOrAfter(highWatermark);
    }

    private void configureFilter() {
        splitStartWatermark = currentIncrementalSplit.getStartupOffset();
        Map<TableId, List<CompletedSnapshotSplitInfo>> splitsInfoMap = new HashMap<>();
        Map<TableId, Offset> tableIdBinlogPositionMap = new HashMap<>();
        Map<TableId, Offset> snapshotMaxHighWatermarks = new HashMap<>();
        Map<TableId, Offset> restoredTableOffsets =
                currentIncrementalSplit.getTableStartupOffsets();
        List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos =
                currentIncrementalSplit.getCompletedSnapshotSplitInfos();

        // calculate the max high watermark of every table
        for (CompletedSnapshotSplitInfo finishedSplitInfo : completedSnapshotSplitInfos) {
            TableId tableId = finishedSplitInfo.getTableId();
            List<CompletedSnapshotSplitInfo> list =
                    splitsInfoMap.getOrDefault(tableId, new ArrayList<>());
            list.add(finishedSplitInfo);
            splitsInfoMap.put(tableId, list);

            Offset highWatermark = finishedSplitInfo.getWatermark().getHighWatermark();
            Offset maxHighWatermark = tableIdBinlogPositionMap.get(tableId);
            if (maxHighWatermark == null || highWatermark.isAfter(maxHighWatermark)) {
                tableIdBinlogPositionMap.put(tableId, highWatermark);
                snapshotMaxHighWatermarks.put(tableId, highWatermark);
            }
        }

        Map<TableId, Offset> emittedBoundaries = new HashMap<>();
        Map<TableId, String> emittedBoundaryTxIds = new HashMap<>();
        Map<TableId, String> splitEmittedTxIds =
                currentIncrementalSplit.getEmittedBoundaryTransactionIds();
        if (currentIncrementalSplit.getTableIds() != null) {
            for (TableId tableId : currentIncrementalSplit.getTableIds()) {
                Offset restoredOffset = restoredTableOffsets.get(tableId);
                Offset effectiveBoundary =
                        restoredOffset != null ? restoredOffset : splitStartWatermark;
                if (splitEmittedTxIds.containsKey(tableId)
                        && effectiveBoundary != null
                        && effectiveBoundary.supportsRecordBoundary()) {
                    emittedBoundaries.put(tableId, effectiveBoundary);
                    emittedBoundaryTxIds.put(tableId, splitEmittedTxIds.get(tableId));
                }
                Offset maxHighWatermark = tableIdBinlogPositionMap.get(tableId);
                if (maxHighWatermark == null) {
                    // The table has no snapshot split in this split: either the split starts from a
                    // log offset (latest-offset mode), or the table was already in the pure
                    // incremental phase before a restore that added other tables. Emit its changes
                    // from the offset it was already read up to. As in latest-offset mode, a record
                    // at exactly that offset is emitted: some dialects (e.g. Oracle SCN) share one
                    // offset between several records, so skipping it could lose data.
                    Offset tableStartupOffset =
                            restoredOffset != null ? restoredOffset : splitStartWatermark;
                    if (tableStartupOffset != null) {
                        tableIdBinlogPositionMap.put(tableId, tableStartupOffset);
                    }
                } else if (restoredOffset != null && restoredOffset.isAfter(maxHighWatermark)) {
                    tableIdBinlogPositionMap.put(tableId, restoredOffset);
                }
            }
        }
        this.finishedSplitsInfo = splitsInfoMap;
        this.maxSplitHighWatermarkMap = tableIdBinlogPositionMap;
        this.snapshotMaxHighWatermarkMap = snapshotMaxHighWatermarks;
        this.tableStartupOffsets = restoredTableOffsets;
        this.emittedRecordBoundaries = emittedBoundaries;
        this.emittedRecordBoundaryTxIds = emittedBoundaryTxIds;
        this.pureBinlogPhaseTables.clear();
    }

    class SchemaChangeStreamSplitter {
        private List<SourceRecords> blockSet;
        private List<SourceRecord> currentBlock;
        private SourceRecord previousRecord;

        public SchemaChangeStreamSplitter() {
            blockSet = new ArrayList<>();
            currentBlock = new ArrayList<>();
            previousRecord = null;
        }

        public Iterator<SourceRecords> split(List<DataChangeEvent> batchEvents) {
            for (int i = 0; i < batchEvents.size(); i++) {
                DataChangeEvent event = batchEvents.get(i);
                SourceRecord currentRecord = event.getRecord();
                if (!shouldEmit(currentRecord)) {
                    continue;
                }

                if (SourceRecordUtils.isSchemaChangeEvent(currentRecord)) {
                    if (!schemaChangeResolver.support(currentRecord)) {
                        continue;
                    }

                    if (previousRecord == null) {
                        // add schema-change-before to first
                        currentBlock.add(
                                WatermarkEvent.createSchemaChangeBeforeWatermark(currentRecord));
                        flipBlock();

                        currentBlock.add(currentRecord);
                    } else if (SourceRecordUtils.isSchemaChangeEvent(previousRecord)) {
                        currentBlock.add(currentRecord);
                    } else {
                        currentBlock.add(
                                WatermarkEvent.createSchemaChangeBeforeWatermark(currentRecord));
                        flipBlock();

                        currentBlock.add(currentRecord);
                    }
                } else if (SourceRecordUtils.isDataChangeRecord(currentRecord)
                        || SourceRecordUtils.isHeartbeatRecord(currentRecord)) {
                    if (previousRecord == null
                            || SourceRecordUtils.isDataChangeRecord(previousRecord)
                            || SourceRecordUtils.isHeartbeatRecord(previousRecord)) {
                        currentBlock.add(currentRecord);
                    } else {
                        endBlock(previousRecord);
                        flipBlock();

                        currentBlock.add(currentRecord);
                    }
                }

                previousRecord = currentRecord;
                if (i == batchEvents.size() - 1) {
                    endBlock(currentRecord);
                    flipBlock();
                }
            }

            endLastBlock(previousRecord);

            if (blockSet.size() > 1) {
                log.debug(
                        "Split events stream into {} batches and mark schema change checkpoint",
                        blockSet.size());
            }

            return blockSet.iterator();
        }

        void flipBlock() {
            if (!currentBlock.isEmpty()) {
                blockSet.add(new SourceRecords(currentBlock));
                currentBlock = new ArrayList<>();
            }
        }

        void endBlock(SourceRecord lastRecord) {
            if (!currentBlock.isEmpty()) {
                if (SourceRecordUtils.isSchemaChangeEvent(lastRecord)) {
                    currentBlock.add(WatermarkEvent.createSchemaChangeAfterWatermark(lastRecord));
                }
            }
        }

        void endLastBlock(SourceRecord lastRecord) {
            endBlock(lastRecord);
            flipBlock();
        }
    }
}
