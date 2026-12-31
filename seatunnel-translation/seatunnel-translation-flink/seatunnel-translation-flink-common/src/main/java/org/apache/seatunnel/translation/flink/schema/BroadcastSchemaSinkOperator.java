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

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.translation.flink.metric.FlinkMetricContext;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class BroadcastSchemaSinkOperator extends AbstractStreamOperator<SeaTunnelRow>
        implements OneInputStreamOperator<SeaTunnelRow, SeaTunnelRow> {

    public static final String METRIC_SINK_PENDING_ROWS = "schemaEvolutionSinkPendingRows";
    static final int DEFAULT_MAX_CACHED_TABLES = 1024;
    private static final int MAX_PENDING_CONTROLS = 10_000;
    private static final long MAX_PENDING_CONTROL_BYTES = 16L * 1024 * 1024;

    private final Map<String, CatalogTable> initialTables = new HashMap<>();
    private final int maxPendingRows;
    private final long maxPendingBytes;
    private final int maxCachedTables;
    private transient ValueState<TableState> tableState;
    private transient ListState<PendingRow> pendingRows;
    private transient Set<String> initializedWriters;
    private transient Map<String, TableRuntimeEntry> tableCache;
    private transient boolean restoredPendingCountsLoaded;
    private transient volatile int totalPendingRows;

    public BroadcastSchemaSinkOperator(List<CatalogTable> tables) {
        this(
                tables,
                SchemaOperator.SCHEMA_CHANGE_BUFFER_MAX_RECORDS.defaultValue(),
                SchemaOperator.SCHEMA_CHANGE_BUFFER_MAX_BYTES.defaultValue(),
                DEFAULT_MAX_CACHED_TABLES);
    }

    public BroadcastSchemaSinkOperator(
            List<CatalogTable> tables, int maxPendingRows, long maxPendingBytes) {
        this(tables, maxPendingRows, maxPendingBytes, DEFAULT_MAX_CACHED_TABLES);
    }

    BroadcastSchemaSinkOperator(
            List<CatalogTable> tables,
            int maxPendingRows,
            long maxPendingBytes,
            int maxCachedTables) {
        if (maxPendingRows <= 0) {
            throw new IllegalArgumentException(
                    SchemaOperator.SCHEMA_CHANGE_BUFFER_MAX_RECORDS.key()
                            + " must be greater than 0, but was "
                            + maxPendingRows);
        }
        if (maxPendingBytes <= 0L) {
            throw new IllegalArgumentException(
                    SchemaOperator.SCHEMA_CHANGE_BUFFER_MAX_BYTES.key()
                            + " must be greater than 0, but was "
                            + maxPendingBytes);
        }
        if (maxCachedTables <= 0) {
            throw new IllegalArgumentException(
                    "maxCachedTables must be greater than 0, but was " + maxCachedTables);
        }
        this.maxPendingRows = maxPendingRows;
        this.maxPendingBytes = maxPendingBytes;
        this.maxCachedTables = maxCachedTables;
        for (CatalogTable table : tables) {
            initialTables.put(table.getTablePath().toString(), table.copy());
        }
    }

    @Getter
    @Setter
    public static class TableState implements Serializable {
        /** Highest applied schema change sequence per producer ID */
        private Map<String, Long> sequences = new HashMap<>();
        /** Out-of-order schema control rows waiting for earlier sequences */
        private Map<String, SeaTunnelRow> controls = new HashMap<>();
        /** Most recently emitted schema change event for post-restore schema refresh */
        private SchemaChangeEvent latestSchema;
        /** Schema change ID corresponding to latestSchema */
        private String latestSchemaId;
        /** Number of data rows currently buffered in pendingRows */
        private int pendingCount;
        /** Estimated bytes of data rows currently buffered in pendingRows */
        private long pendingBytes;
        /** Estimated bytes of out-of-order schema controls currently buffered in controls */
        private long pendingControlBytes;
    }

    @Getter
    @Setter
    public static class PendingRow implements Serializable {
        /** Buffered data row waiting for its required schema change */
        private SeaTunnelRow row;
        /** Original Flink event timestamp */
        private long timestamp;
        /** Whether the original StreamRecord carried an explicit timestamp */
        private boolean hasTimestamp;

        public PendingRow() {}

        public PendingRow(StreamRecord<SeaTunnelRow> record) {
            row = record.getValue();
            timestamp = record.getTimestamp();
            hasTimestamp = record.hasTimestamp();
        }
    }

    private static final class TableRuntimeEntry {
        /** Cached keyed TableState kept in sync with tableState on every mutation */
        private final TableState state;
        /** Most recent required schema change ID already verified as satisfied for this table */
        private String lastReadySchemaId;

        private TableRuntimeEntry(TableState state) {
            this.state = state;
        }
    }

    @Override
    public void open() throws Exception {
        super.open();
        new FlinkMetricContext(getRuntimeContext())
                .gauge(METRIC_SINK_PENDING_ROWS, () -> totalPendingRows);
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        ValueStateDescriptor<TableState> tableStateDescriptor =
                new ValueStateDescriptor<>("table-schema-progress", TableState.class);
        tableState = getPartitionedState(tableStateDescriptor);
        pendingRows =
                getPartitionedState(
                        new ListStateDescriptor<>("table-schema-pending-rows", PendingRow.class));
        initializedWriters = new HashSet<>();
        tableCache = new LinkedHashMap<>(16, 0.75f, true);
        totalPendingRows = 0;
        restoredPendingCountsLoaded = false;

        KeyedStateBackend<String> keyedStateBackend = getKeyedStateBackend();
        if (context.isRestored() && keyedStateBackend != null) {
            keyedStateBackend.applyToAllKeys(
                    VoidNamespace.INSTANCE,
                    VoidNamespaceSerializer.INSTANCE,
                    tableStateDescriptor,
                    (key, state) -> {
                        TableState value = state.value();
                        if (value != null && value.pendingCount > 0) {
                            totalPendingRows += value.pendingCount;
                        }
                    });
            restoredPendingCountsLoaded = true;
        }
    }

    @Override
    public void processElement(StreamRecord<SeaTunnelRow> record) throws Exception {
        String table = (String) getCurrentKey();
        TableRuntimeEntry entry = tableCache.get(table);
        if (entry == null) {
            TableState loaded = tableState.value();
            if (loaded == null) {
                loaded = new TableState();
            }
            entry = new TableRuntimeEntry(loaded);
            tableCache.put(table, entry);
            if (tableCache.size() > maxCachedTables) {
                Iterator<Map.Entry<String, TableRuntimeEntry>> iterator =
                        tableCache.entrySet().iterator();
                while (tableCache.size() > maxCachedTables && iterator.hasNext()) {
                    TableState candidate = iterator.next().getValue().state;
                    if (candidate.pendingCount == 0 && candidate.controls.isEmpty()) {
                        iterator.remove();
                    }
                }
            }
            if (initializedWriters.add(table)) {
                if (!restoredPendingCountsLoaded) {
                    totalPendingRows += loaded.pendingCount;
                }
                if (loaded.latestSchema != null) {
                    RestoreTableSchemaEvent restore =
                            new RestoreTableSchemaEvent(
                                    loaded.latestSchema.getChangeAfter().copy());
                    restore.setJobId(loaded.latestSchema.getJobId());
                    emitSchema(restore, loaded.latestSchemaId);
                }
            }
        }

        TableState state = entry.state;
        SeaTunnelRow row = record.getValue();
        if (SchemaEvolutionControlMessage.isSchemaBroadcast(row)) {
            if (applyControl(table, row, entry)) {
                tableState.update(state);
            }
            return;
        }
        if (state.pendingCount == 0 && isReadyFast(row, entry)) {
            SchemaEvolutionControlMessage.clearRequiredSchemaChange(row);
            output.collect(record);
            return;
        }
        long bytes = estimateBytes(row);
        if (state.pendingCount >= maxPendingRows || state.pendingBytes + bytes > maxPendingBytes) {
            throw new IllegalStateException(
                    String.format(
                            "Schema buffer limit exceeded for table %s (rows=%d/%d, bytes=%d/%d). "
                                    + "Increase %s / %s or shorten the checkpoint interval.",
                            table,
                            state.pendingCount,
                            maxPendingRows,
                            state.pendingBytes + bytes,
                            maxPendingBytes,
                            SchemaOperator.SCHEMA_CHANGE_BUFFER_MAX_RECORDS.key(),
                            SchemaOperator.SCHEMA_CHANGE_BUFFER_MAX_BYTES.key()));
        }
        pendingRows.add(new PendingRow(record));
        state.pendingCount++;
        state.pendingBytes += bytes;
        totalPendingRows++;
        tableState.update(state);
    }

    private boolean applyControl(String table, SeaTunnelRow row, TableRuntimeEntry entry)
            throws Exception {
        TableState state = entry.state;
        String id = SchemaEvolutionControlMessage.schemaChangeId(row);
        int separator = requireValidSeparator(id);
        long sequence = parsePositiveSequence(id, separator);
        String producer = id.substring(0, separator);
        if (sequence <= state.sequences.getOrDefault(producer, 0L)) {
            return false;
        }
        boolean modified = false;
        if (!state.controls.containsKey(id)) {
            long controlBytes = estimateControlBytes(row);
            if (state.controls.size() >= MAX_PENDING_CONTROLS
                    || state.pendingControlBytes + controlBytes > MAX_PENDING_CONTROL_BYTES) {
                throw new IllegalStateException("Schema control limit exceeded for table " + table);
            }
            state.controls.put(id, row);
            state.pendingControlBytes += controlBytes;
            modified = true;
        }
        long next = state.sequences.getOrDefault(producer, 0L) + 1;
        String nextId = SchemaEvolutionControlMessage.schemaChangeId(producer, next);
        while (state.controls.containsKey(nextId)) {
            SeaTunnelRow control = state.controls.get(nextId);
            SchemaChangeEvent event = SchemaEvolutionControlMessage.schemaChangeEvent(control);
            if (table.equals(event.tablePath().toString())
                    && !SchemaEvolutionControlMessage.isFilteredSchemaChange(control)) {
                SchemaRestorePlanGenerator.generate(initialTables.get(table), event);
                emitSchema(event, nextId);
                state.latestSchema = event;
                state.latestSchemaId = nextId;
            }
            state.controls.remove(nextId);
            state.pendingControlBytes -= estimateControlBytes(control);
            state.sequences.put(producer, next);
            modified = true;
            drainRows(entry);
            nextId = SchemaEvolutionControlMessage.schemaChangeId(producer, ++next);
        }
        return modified;
    }

    private boolean isReadyFast(SeaTunnelRow row, TableRuntimeEntry entry) {
        String id = SchemaEvolutionControlMessage.requiredSchemaChangeId(row);
        if (id == null || id.equals(entry.lastReadySchemaId)) {
            return true;
        }
        int separator = requireValidSeparator(id);
        long sequence = parsePositiveSequence(id, separator);
        String producer = id.substring(0, separator);
        if (entry.state.sequences.getOrDefault(producer, 0L) >= sequence) {
            entry.lastReadySchemaId = id;
            return true;
        }
        return false;
    }

    private int requireValidSeparator(String id) {
        int separator =
                id == null ? -1 : id.lastIndexOf(SchemaEvolutionControlMessage.SEQUENCE_SEPARATOR);
        if (separator <= 0 || separator == id.length() - 1) {
            throw new IllegalArgumentException("Invalid schema change id: " + id);
        }
        return separator;
    }

    private long parsePositiveSequence(String id, int separator) {
        try {
            long sequence = Long.parseLong(id.substring(separator + 1));
            if (sequence <= 0) {
                throw new IllegalArgumentException("Invalid schema change id: " + id);
            }
            return sequence;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid schema change id: " + id, e);
        }
    }

    private void drainRows(TableRuntimeEntry entry) throws Exception {
        TableState state = entry.state;
        if (state.pendingCount == 0) {
            return;
        }
        List<PendingRow> remaining = new ArrayList<>();
        boolean blocked = false;
        for (PendingRow pending : pendingRows.get()) {
            blocked = blocked || !isReadyFast(pending.row, entry);
            if (blocked) {
                remaining.add(pending);
            } else {
                state.pendingCount--;
                state.pendingBytes -= estimateBytes(pending.row);
                totalPendingRows = Math.max(0, totalPendingRows - 1);
                SchemaEvolutionControlMessage.clearRequiredSchemaChange(pending.row);
                output.collect(
                        pending.hasTimestamp
                                ? new StreamRecord<>(pending.row, pending.timestamp)
                                : new StreamRecord<>(pending.row));
            }
        }
        pendingRows.update(remaining);
    }

    private void emitSchema(SchemaChangeEvent event, String id) {
        output.collect(
                new StreamRecord<>(SchemaEvolutionControlMessage.sinkSchemaChangeRow(event, id)));
    }

    private long estimateBytes(SeaTunnelRow row) {
        return Math.max(64L, row.getBytesSize());
    }

    private long estimateControlBytes(SeaTunnelRow row) {
        return Math.max(
                64L,
                2L
                        * (SchemaEvolutionControlMessage.schemaChangeId(row).length()
                                + SchemaEvolutionControlMessage.schemaChangeEvent(row)
                                        .toString()
                                        .length()));
    }
}
