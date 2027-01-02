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

package org.apache.seatunnel.connectors.cdc.base.source.reader;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.event.MessageDelayedEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotPhaseEvent;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SourceSplitStateBase;
import org.apache.seatunnel.connectors.cdc.base.utils.MessageDelayedEventLimiter;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordEmitter;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.data.Envelope;
import io.debezium.relational.TableId;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isHighWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isLowWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isSchemaChangeAfterWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isSchemaChangeBeforeWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.getFetchTimestamp;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.getGtid;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.getMessageTimestamp;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.getTableId;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isDataChangeRecord;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isHeartbeatRecord;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isSchemaChangeEvent;

/**
 * The {@link RecordEmitter} implementation for {@link IncrementalSourceReader}.
 *
 * <p>The {@link RecordEmitter} buffers the snapshot records of split and call the stream reader to
 * emit records rather than emit the records directly.
 */
@Slf4j
public class IncrementalSourceRecordEmitter<T>
        implements RecordEmitter<SourceRecords, T, SourceSplitStateBase> {

    private static final String CDC_RECORD_FETCH_DELAY = "CDCRecordFetchDelay";
    private static final String CDC_RECORD_EMIT_DELAY = "CDCRecordEmitDelay";

    protected final DebeziumDeserializationSchema<T> debeziumDeserializationSchema;
    protected final OutputCollector<T> outputCollector;

    protected final OffsetFactory offsetFactory;

    protected final SourceReader.Context context;
    protected final Counter recordFetchDelay;
    protected final Counter recordEmitDelay;
    protected final EventListener eventListener;
    protected final MessageDelayedEventLimiter delayedEventLimiter =
            new MessageDelayedEventLimiter(Duration.ofSeconds(1), 0.5d);

    /**
     * The record whose offset is already resolved for the emission in progress, and the resolved
     * offset itself. Both the split state update and the pure increment phase check need the
     * position of the same record, and resolving a position copies the Debezium offset map and
     * rebuilds the dialect specific {@link Offset} instance, so it is resolved only once.
     */
    private SourceRecord resolvedPositionRecord;

    private Offset resolvedPosition;

    public IncrementalSourceRecordEmitter(
            DebeziumDeserializationSchema<T> debeziumDeserializationSchema,
            OffsetFactory offsetFactory,
            SourceReader.Context context) {
        this.debeziumDeserializationSchema = debeziumDeserializationSchema;
        this.outputCollector = new OutputCollector<>();
        this.offsetFactory = offsetFactory;
        this.context = context;
        this.recordFetchDelay = context.getMetricsContext().counter(CDC_RECORD_FETCH_DELAY);
        this.recordEmitDelay = context.getMetricsContext().counter(CDC_RECORD_EMIT_DELAY);
        this.eventListener = context.getEventListener();
    }

    @Override
    public void emitRecord(
            SourceRecords sourceRecords, Collector<T> collector, SourceSplitStateBase splitState)
            throws Exception {
        final Iterator<SourceRecord> elementIterator = sourceRecords.iterator();
        while (elementIterator.hasNext()) {
            SourceRecord next = elementIterator.next();
            try {
                reportMetrics(next);
                resolvedPositionRecord = null;
                resolvedPosition = null;
                processElement(next, collector, splitState);
                markEnterPureIncrementPhase(next, splitState);
            } finally {
                // Keep the cache to the record whose emission is in progress: an idle reader must
                // not retain the last Debezium event (row images included), and a downstream
                // exception must not leave it reachable either.
                resolvedPositionRecord = null;
                resolvedPosition = null;
            }
        }
    }

    protected void reportMetrics(SourceRecord element) {
        long now = System.currentTimeMillis();
        // record the latest process time
        Long messageTimestamp = getMessageTimestamp(element);

        if (messageTimestamp != null && messageTimestamp > 0L) {
            // report fetch delay
            Long fetchTimestamp = getFetchTimestamp(element);
            if (fetchTimestamp != null) {
                long fetchDelay = fetchTimestamp - messageTimestamp;
                recordFetchDelay.set(fetchDelay > 0 ? fetchDelay : 0);
            }
            // report emit delay
            long emitDelay = now - messageTimestamp;
            recordEmitDelay.set(emitDelay > 0 ? emitDelay : 0);

            // limit the emit event frequency
            if (delayedEventLimiter.acquire(messageTimestamp)) {
                eventListener.onEvent(new MessageDelayedEvent(emitDelay, element.toString()));
            }
        }
    }

    protected void processElement(
            SourceRecord element, Collector<T> output, SourceSplitStateBase splitState)
            throws Exception {
        if (isWatermarkEvent(element)) {
            if (isLowWatermarkEvent(element) && splitState.isSnapshotSplitState()) {
                splitState.asSnapshotSplitState().setLowWatermark(getWatermark(element));
            } else if (isHighWatermarkEvent(element) && splitState.isSnapshotSplitState()) {
                splitState.asSnapshotSplitState().setHighWatermark(getWatermark(element));
            } else if ((isSchemaChangeBeforeWatermarkEvent(element)
                            || isSchemaChangeAfterWatermarkEvent(element))
                    && splitState.isIncrementalSplitState()) {
                emitElement(element, output);
            }
        } else if (isSchemaChangeEvent(element) && splitState.isIncrementalSplitState()) {
            Offset position = resolvePosition(element);
            splitState.asIncrementalSplitState().setStartupOffset(position);
            emitElement(element, output);
        } else if (isDataChangeRecord(element)) {
            if (splitState.isIncrementalSplitState()) {
                Offset position = resolvePosition(element);
                IncrementalSplitState incrementalSplitState = splitState.asIncrementalSplitState();
                emitElement(element, output);
                if (isPrimaryKeyUpdateDelete(element)) {
                    // Debezium splits a primary-key UPDATE into a DELETE (with __debezium.newkey)
                    // followed by a CREATE at the exact same offset/row. Defer advancing
                    // startupOffset and recording an emitted boundary until the paired CREATE
                    // finishes so a checkpoint/crash in between replays both halves.
                } else if (position != null
                        && (position.supportsRecordBoundary()
                                || incrementalSplitState.hasPendingTableStartupTimestamps())) {
                    incrementalSplitState.recordEmittedData(
                            tryGetTableId(element),
                            position,
                            tryGetTransactionId(element),
                            getMessageTimestamp(element));
                } else {
                    incrementalSplitState.setStartupOffset(position);
                }
            } else {
                emitElement(element, output);
            }
        } else if (isHeartbeatRecord(element)) {
            if (splitState.isIncrementalSplitState()) {
                Offset position = resolvePosition(element);
                splitState.asIncrementalSplitState().setStartupOffset(position);
            }
            emitElement(element, output);
        } else {
            emitElement(element, output);
        }
    }

    private static boolean isPrimaryKeyUpdateDelete(SourceRecord element) {
        return element.headers() != null
                && element.headers().lastWithName("__debezium.newkey") != null;
    }

    private static TableId tryGetTableId(SourceRecord element) {
        if (!(element.value() instanceof Struct)) {
            return null;
        }
        Struct value = (Struct) element.value();
        if (value.schema() == null || value.schema().field(Envelope.FieldName.SOURCE) == null) {
            return null;
        }
        if (value.getStruct(Envelope.FieldName.SOURCE) == null) {
            return null;
        }
        return getTableId(element);
    }

    private static String tryGetTransactionId(SourceRecord element) {
        if (!(element.value() instanceof Struct)) {
            return null;
        }
        Struct value = (Struct) element.value();
        if (value.schema() == null || value.schema().field(Envelope.FieldName.SOURCE) == null) {
            return null;
        }
        return getGtid(element);
    }

    private void markEnterPureIncrementPhase(
            SourceRecord element, SourceSplitStateBase splitState) {
        if (splitState.isIncrementalSplitState()) {
            IncrementalSplitState incrementalSplitState = splitState.asIncrementalSplitState();
            if (incrementalSplitState.isEnterPureIncrementPhase()) {
                return;
            }
            if (isDataChangeRecord(element) && isPrimaryKeyUpdateDelete(element)) {
                return;
            }
            Offset position = resolvePosition(element);
            if (incrementalSplitState.markEnterPureIncrementPhaseIfNeed(
                    position, tryGetTransactionId(element))) {
                log.info(
                        "The current record position {} is after the maxSnapshotSplitsHighWatermark {}, "
                                + "mark enter pure increment phase.",
                        position,
                        incrementalSplitState.getMaxSnapshotSplitsHighWatermark());
                log.info("Clean the IncrementalSplit#completedSnapshotSplitInfos to empty.");

                CompletedSnapshotPhaseEvent completedSnapshotPhaseEvent =
                        new CompletedSnapshotPhaseEvent(incrementalSplitState.getTableIds());
                context.sendSourceEventToEnumerator(completedSnapshotPhaseEvent);
            }
        }
    }

    /**
     * Resolves the {@link Offset} of a snapshot low or high watermark from its Debezium offset map.
     *
     * <p>A watermark signal carries no row fields: its value only holds the split id and the
     * watermark kind. It must therefore keep the offset-map dispatch instead of going through the
     * overridable {@link #getOffsetPosition(SourceRecord)}, which a custom emitter may implement by
     * reading ordinary row fields the watermark does not have.
     */
    private Offset getWatermark(SourceRecord watermarkEvent) {
        return getOffsetPosition(watermarkEvent.sourceOffset());
    }

    public Offset getOffsetPosition(SourceRecord dataRecord) {
        return getOffsetPosition(dataRecord.sourceOffset());
    }

    public Offset getOffsetPosition(Map<String, ?> offset) {
        Map<String, String> offsetStrMap = new HashMap<>();
        for (Map.Entry<String, ?> entry : offset.entrySet()) {
            offsetStrMap.put(
                    entry.getKey(), entry.getValue() == null ? null : entry.getValue().toString());
        }
        return offsetFactory.specific(offsetStrMap);
    }

    /**
     * Resolves the {@link Offset} of a record, reusing the value already resolved for the record
     * that is currently being emitted. The split state update and the pure increment phase check
     * run for the same record, so they share a single resolution instead of rebuilding an identical
     * offset for every record read before the split enters the pure increment phase.
     */
    private Offset resolvePosition(SourceRecord element) {
        if (resolvedPositionRecord != element) {
            resolvedPosition = getOffsetPosition(element);
            resolvedPositionRecord = element;
        }
        return resolvedPosition;
    }

    protected void emitElement(SourceRecord element, Collector<T> output) throws Exception {
        outputCollector.output = output;
        debeziumDeserializationSchema.deserialize(element, outputCollector);
    }

    private class OutputCollector<T> implements Collector<T> {
        private Collector<T> output;

        @Override
        public void collect(T record) {
            output.collect(record);
        }

        @Override
        public void collect(SchemaChangeEvent event) {
            eventListener.onEvent(event);
            output.collect(event);
        }

        @Override
        public void markSchemaChangeBeforeCheckpoint() {
            output.markSchemaChangeBeforeCheckpoint();
        }

        @Override
        public void markSchemaChangeAfterCheckpoint() {
            output.markSchemaChangeAfterCheckpoint();
        }

        @Override
        public Object getCheckpointLock() {
            return output.getCheckpointLock();
        }
    }
}
