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

package org.apache.seatunnel.connectors.seatunnel.bigtable.source;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.bigtable.client.BigtableClient;
import org.apache.seatunnel.connectors.seatunnel.bigtable.config.BigtableParameters;
import org.apache.seatunnel.connectors.seatunnel.bigtable.format.BigtableDeserializationFormat;

import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import com.google.protobuf.ByteString;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Reads rows from a single {@link BigtableSourceSplit} and emits {@link SeaTunnelRow} records.
 *
 * <p>The column schema is derived from the {@link SeaTunnelRowType}. Each field name must follow
 * the pattern {@code columnFamily:qualifier}, except the special name {@code rowkey} which maps to
 * the Bigtable row key.
 */
@Slf4j
public class BigtableSourceReader implements SourceReader<SeaTunnelRow, BigtableSourceSplit> {

    private static final String ROW_KEY_FIELD = "rowkey";

    private final Deque<BigtableSourceSplit> pendingSplits = new ConcurrentLinkedDeque<>();
    private final Context context;
    private final SeaTunnelRowType rowType;
    private final BigtableParameters parameters;
    private final BigtableDeserializationFormat deserializationFormat;
    private volatile boolean noMoreSplits = false;
    private BigtableClient bigtableClient;

    /** The split currently being read. Persisted in checkpoint to survive failover. */
    private volatile BigtableSourceSplit currentSplit = null;

    /**
     * Guards compound reader-state transitions so a concurrent {@link #snapshotState(long)} never
     * observes a half-updated view of {@code pendingSplits} and {@code currentSplit}. The actual
     * {@code readRows} network scan is intentionally kept outside this lock.
     */
    private final Object stateLock = new Object();

    /**
     * Flags for the fields that are populated from the Bigtable row key. Resolved once from {@code
     * rowkey_column} config, falling back to the literal field name {@value ROW_KEY_FIELD} when not
     * configured.
     */
    private final boolean[] rowKeyFieldFlags;

    /**
     * Declared row-type field indexes grouped by column family and qualifier, resolved once from
     * the field names. A {@code family:qualifier} field name may be declared more than once, so
     * every field index fed by a cell is kept.
     */
    private final Map<String, Map<ByteString, int[]>> cellFieldsByFamily;
    /**
     * Fields whose configured qualifier contains the Unicode replacement character, keyed by the
     * qualifier decoded the way the previous string concatenation decoded it. A Bigtable qualifier
     * is arbitrary bytes, so a configured name that only matched a non-UTF-8 qualifier through
     * replacement decoding must keep working; exact byte matches are preferred for every other
     * name.
     */
    private final Map<String, Map<String, int[]>> legacyQualifierFieldsByFamily;

    public BigtableSourceReader(
            BigtableParameters parameters, Context context, SeaTunnelRowType rowType) {
        this(parameters, context, rowType, null);
    }

    BigtableSourceReader(
            BigtableParameters parameters,
            Context context,
            SeaTunnelRowType rowType,
            BigtableClient bigtableClient) {
        this.parameters = parameters;
        this.context = context;
        this.rowType = rowType;
        this.bigtableClient = bigtableClient;
        this.deserializationFormat = new BigtableDeserializationFormat();

        Set<String> rowKeyFieldNames;
        if (parameters.getRowkeyColumns() != null && !parameters.getRowkeyColumns().isEmpty()) {
            rowKeyFieldNames = new HashSet<>(parameters.getRowkeyColumns());
        } else {
            rowKeyFieldNames = Collections.singleton(ROW_KEY_FIELD);
        }

        String[] fieldNames = rowType.getFieldNames();
        this.rowKeyFieldFlags = new boolean[fieldNames.length];
        Map<String, Map<String, List<Integer>>> fieldsByCell = new HashMap<>();
        for (int i = 0; i < fieldNames.length; i++) {
            String fieldName = fieldNames[i];
            if (rowKeyFieldNames.contains(fieldName)) {
                rowKeyFieldFlags[i] = true;
                continue;
            }
            int separator = fieldName.indexOf(':');
            if (separator < 0) {
                // Not a column reference, so the field stays null for every row.
                continue;
            }
            fieldsByCell
                    .computeIfAbsent(
                            fieldName.substring(0, separator), familyName -> new HashMap<>())
                    .computeIfAbsent(
                            fieldName.substring(separator + 1), qualifier -> new ArrayList<>())
                    .add(i);
        }
        this.cellFieldsByFamily = new HashMap<>(fieldsByCell.size());
        this.legacyQualifierFieldsByFamily = new HashMap<>();
        for (Map.Entry<String, Map<String, List<Integer>>> family : fieldsByCell.entrySet()) {
            Map<ByteString, int[]> qualifierFields = new HashMap<>(family.getValue().size());
            Map<String, int[]> legacyQualifierFields = new HashMap<>();
            for (Map.Entry<String, List<Integer>> qualifier : family.getValue().entrySet()) {
                String configuredName = qualifier.getKey();
                ByteString exactQualifier = ByteString.copyFromUtf8(configuredName);
                if (!exactQualifier.toStringUtf8().equals(configuredName)) {
                    // An unpaired surrogate has no UTF-8 encoding, so the encoded bytes describe a
                    // different name. The previous decoded-name comparison could never match such
                    // a name either, so keep the missing-cell behavior instead of aliasing a real
                    // cell that holds the substituted replacement bytes.
                    continue;
                }
                int[] indexes = qualifier.getValue().stream().mapToInt(Integer::intValue).toArray();
                qualifierFields.put(exactQualifier, indexes);
                if (configuredName.indexOf('\uFFFD') >= 0) {
                    // The configured name relies on replacement decoding, so record it under the
                    // decoded form it used to be compared with.
                    legacyQualifierFields.put(configuredName, indexes);
                }
            }
            this.cellFieldsByFamily.put(family.getKey(), qualifierFields);
            if (!legacyQualifierFields.isEmpty()) {
                this.legacyQualifierFieldsByFamily.put(family.getKey(), legacyQualifierFields);
            }
        }
    }

    @Override
    public void open() throws Exception {
        if (bigtableClient == null) {
            bigtableClient = BigtableClient.createInstance(parameters);
        }
    }

    @Override
    public void close() throws IOException {
        if (bigtableClient != null) {
            bigtableClient.close();
            bigtableClient = null;
        }
    }

    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        final BigtableSourceSplit split;
        synchronized (stateLock) {
            // Poll and assign currentSplit atomically so a concurrent snapshotState() always sees a
            // consistent (pendingSplits, currentSplit) pair, and the in-flight split can be
            // re-enqueued on restore.
            split = pendingSplits.poll();
            if (Objects.nonNull(split)) {
                currentSplit = split;
            }
        }
        if (Objects.nonNull(split)) {
            // The network scan runs outside stateLock; only output.collect() takes the checkpoint
            // lock inside readSplit().
            readSplit(split, output);
            synchronized (stateLock) {
                currentSplit = null;
            }
        } else if (noMoreSplits && pendingSplits.isEmpty()) {
            log.info("Closed the bounded Bigtable source");
            context.signalNoMoreElement();
        } else {
            log.warn("Waiting for Bigtable split, sleeping 1s");
            Thread.sleep(1000L);
        }
    }

    private void readSplit(BigtableSourceSplit split, Collector<SeaTunnelRow> output) {
        Query query = buildQuery(split);
        // Stream rows one at a time to avoid buffering the full result in memory.
        // Each collect() acquires the checkpoint lock only for the emit, not for the network read.
        bigtableClient
                .getDataClient()
                .readRows(query)
                .forEach(
                        bigtableRow -> {
                            SeaTunnelRow seaTunnelRow = convertRow(bigtableRow);
                            synchronized (output.getCheckpointLock()) {
                                output.collect(seaTunnelRow);
                                // Update progress under the same lock as collect for consistent
                                // snapshots
                                split.setLastReadRowKey(bigtableRow.getKey().toStringUtf8());
                            }
                        });
    }

    private Query buildQuery(BigtableSourceSplit split) {
        Query query = Query.create(parameters.getTable());

        // Resume from lastReadRowKey after checkpoint restore when present
        String startKey = split.getResumeStartRowKey();
        String endKey = split.getEndRowKey();
        if (!startKey.isEmpty() && !endKey.isEmpty()) {
            query.range(startKey, endKey);
        } else if (!startKey.isEmpty()) {
            query.range(startKey, null);
        } else if (!endKey.isEmpty()) {
            query.range(null, endKey);
        }

        if (parameters.getScanRowLimit() > 0) {
            query.limit(parameters.getScanRowLimit());
        }

        Filters.Filter filter = buildFilter();
        if (filter != null) {
            query.filter(filter);
        }

        return query;
    }

    private Filters.Filter buildFilter() {
        List<Filters.Filter> filters = new ArrayList<>();

        if (parameters.getMaxVersions() > 0) {
            filters.add(Filters.FILTERS.limit().cellsPerColumn(parameters.getMaxVersions()));
        }

        Long startTs = parameters.getStartTimestamp();
        Long endTs = parameters.getEndTimestamp();
        if (startTs != null && endTs != null) {
            filters.add(Filters.FILTERS.timestamp().range().of(startTs, endTs));
        } else if (startTs != null) {
            filters.add(Filters.FILTERS.timestamp().range().startClosed(startTs));
        } else if (endTs != null) {
            filters.add(Filters.FILTERS.timestamp().range().endOpen(endTs));
        }

        if (filters.isEmpty()) {
            return null;
        }
        if (filters.size() == 1) {
            return filters.get(0);
        }
        Filters.ChainFilter chain = Filters.FILTERS.chain();
        for (Filters.Filter f : filters) {
            chain = chain.filter(f);
        }
        return chain;
    }

    /**
     * Converts a Bigtable {@link Row} into a {@link SeaTunnelRow}.
     *
     * <p>Field names drive the mapping:
     *
     * <ul>
     *   <li>Fields listed in {@code rowkey_column} config (or the literal {@value ROW_KEY_FIELD}
     *       when the option is absent) → the row key bytes
     *   <li>{@code familyName:qualifier} → the latest cell value for that column
     * </ul>
     */
    private SeaTunnelRow convertRow(Row bigtableRow) {
        String[] fieldNames = rowType.getFieldNames();
        ByteString[] rawCells = new ByteString[fieldNames.length];
        // Cells are ordered by timestamp descending, so the first cell of a column is the latest
        // one and later versions of the same column are ignored.
        for (RowCell cell : bigtableRow.getCells()) {
            Map<ByteString, int[]> qualifierFields = cellFieldsByFamily.get(cell.getFamily());
            if (qualifierFields == null) {
                continue;
            }
            int[] fieldIndexes = qualifierFields.get(cell.getQualifier());
            if (fieldIndexes == null) {
                fieldIndexes = legacyFieldIndexes(cell);
                if (fieldIndexes == null) {
                    continue;
                }
            }
            ByteString value = cell.getValue();
            for (int fieldIndex : fieldIndexes) {
                if (rawCells[fieldIndex] == null) {
                    rawCells[fieldIndex] = value;
                }
            }
        }

        ByteString rowKey = null;
        for (int i = 0; i < fieldNames.length; i++) {
            if (rowKeyFieldFlags[i]) {
                if (rowKey == null) {
                    rowKey = bigtableRow.getKey();
                }
                rawCells[i] = rowKey;
            }
        }
        return deserializationFormat.deserialize(rawCells, rowType);
    }

    /**
     * Returns the fields of a configured replacement-character qualifier that matches the cell only
     * after decoding the raw bytes with replacement, or {@code null} when no configured name relies
     * on that legacy comparison. The exact byte lookup runs first, so ordinary qualifiers never
     * reach this path.
     */
    private int[] legacyFieldIndexes(RowCell cell) {
        Map<String, int[]> legacyQualifiers = legacyQualifierFieldsByFamily.get(cell.getFamily());
        if (legacyQualifiers == null) {
            return null;
        }
        return legacyQualifiers.get(cell.getQualifier().toStringUtf8());
    }

    @Override
    public List<BigtableSourceSplit> snapshotState(long checkpointId) {
        synchronized (stateLock) {
            List<BigtableSourceSplit> state = new ArrayList<>();
            // Include the split currently being read so it can be re-enqueued on restore.
            if (currentSplit != null) {
                state.add(currentSplit);
            }
            state.addAll(pendingSplits);
            return state;
        }
    }

    @Override
    public void addSplits(List<BigtableSourceSplit> splits) {
        synchronized (stateLock) {
            pendingSplits.addAll(splits);
        }
    }

    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {}
}
