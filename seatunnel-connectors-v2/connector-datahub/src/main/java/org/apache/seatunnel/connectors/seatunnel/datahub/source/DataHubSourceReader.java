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

package org.apache.seatunnel.connectors.seatunnel.datahub.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.DatahubClientBuilder;
import com.aliyun.datahub.client.auth.AliyunAccount;
import com.aliyun.datahub.client.common.DatahubConfig;
import com.aliyun.datahub.client.http.HttpConfig;
import com.aliyun.datahub.client.model.CursorType;
import com.aliyun.datahub.client.model.FieldType;
import com.aliyun.datahub.client.model.GetCursorResult;
import com.aliyun.datahub.client.model.GetRecordsResult;
import com.aliyun.datahub.client.model.GetTopicResult;
import com.aliyun.datahub.client.model.RecordEntry;
import com.aliyun.datahub.client.model.RecordSchema;
import com.aliyun.datahub.client.model.RecordType;
import com.aliyun.datahub.client.model.TupleRecordData;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.ACCESS_ID;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.ACCESS_KEY;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.PROJECT;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.TOPIC;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.END_SEQUENCE;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.FETCH_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.SHARD_ID;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.START_SEQUENCE;

/**
 * Reads and validates one shard range. Durable state tracks acknowledged output by sequence. Live
 * pagination uses the SDK cursor.
 */
final class DataHubSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    private final SingleSplitReaderContext context;
    private final DatahubClient client;
    private final String project;
    private final String topic;
    private final String shard;
    private final String tableId;
    private final SeaTunnelRowType rowType;
    private final long startSequence;
    private final long endSequence;
    private final int fetchSize;

    // Store a stable sequence in checkpoints. SDK cursor strings are used only for live reads.
    private volatile long nextSequence;
    private String cursor;
    private RecordSchema schema;
    private int[] fieldPositions;

    DataHubSourceReader(
            SingleSplitReaderContext context, ReadonlyConfig options, CatalogTable table) {
        this(context, options, table, createClient(options));
    }

    DataHubSourceReader(
            SingleSplitReaderContext context,
            ReadonlyConfig options,
            CatalogTable table,
            DatahubClient client) {
        this.context = context;
        this.client = client;
        this.project = options.get(PROJECT);
        this.topic = options.get(TOPIC);
        this.shard = options.get(SHARD_ID);
        this.rowType = table.getSeaTunnelRowType();
        this.tableId = table.getTablePath().toString();
        this.startSequence = options.get(START_SEQUENCE);
        this.nextSequence = startSequence;
        this.endSequence = options.get(END_SEQUENCE);
        this.fetchSize = options.get(FETCH_SIZE);
    }

    /**
     * Resolve and validate the field projection before reading any data from the shard.
     *
     * <p>Do this before seeking so an incompatible topic or field fails even for a small range.
     */
    @Override
    public void open() throws IOException {
        GetTopicResult topicInfo = client.getTopic(project, topic);
        if (topicInfo.getRecordType() != RecordType.TUPLE || topicInfo.getRecordSchema() == null) {
            throw failure("only TUPLE topics with a record schema are supported");
        }
        schema = topicInfo.getRecordSchema();
        fieldPositions = new int[rowType.getTotalFields()];
        for (int index = 0; index < fieldPositions.length; index++) {
            String name = rowType.getFieldName(index);
            int position = schema.getFieldIndex(name);
            if (position < 0
                    || !matches(
                            schema.getField(position).getType(),
                            rowType.getFieldType(index).getSqlType())) {
                throw failure("configured field is missing or has an incompatible type: " + name);
            }
            fieldPositions[index] = position;
        }
    }

    /**
     * Read one bounded page and advance the checkpoint only after each row is emitted.
     *
     * <p>A checkpoint can observe only offsets whose records have already been collected.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws IOException {
        if (noMoreSplits) {
            return;
        }
        if (nextSequence < endSequence) {
            if (cursor == null) {
                GetCursorResult resolved =
                        client.getCursor(project, topic, shard, CursorType.SEQUENCE, nextSequence);
                if (resolved.getSequence() != nextSequence
                        || resolved.getCursor() == null
                        || resolved.getCursor().isEmpty()) {
                    throw failure("cannot resolve the requested sequence");
                }
                cursor = resolved.getCursor();
            }
            int limit = (int) Math.min(fetchSize, endSequence - nextSequence);
            GetRecordsResult page = client.getRecords(project, topic, shard, schema, cursor, limit);
            List<RecordEntry> records = page.getRecords();
            if (records == null
                    || records.isEmpty()
                    || records.size() > limit
                    || records.size() != page.getRecordCount()) {
                throw failure("received an incomplete or invalid page");
            }
            synchronized (output.getCheckpointLock()) {
                for (RecordEntry entry : records) {
                    if (entry.getSequence() != nextSequence) {
                        throw failure("received unexpected sequence " + entry.getSequence());
                    }
                    SeaTunnelRow row =
                            new SeaTunnelRow(
                                    projectFields((TupleRecordData) entry.getRecordData()));
                    row.setTableId(tableId);
                    output.collect(row);
                    nextSequence++;
                }
            }
            String nextCursor = page.getNextCursor();
            if (nextSequence < endSequence
                    && (nextCursor == null || nextCursor.isEmpty() || nextCursor.equals(cursor))) {
                throw failure("server did not advance the cursor");
            }
            cursor = nextCursor;
        }
        if (nextSequence == endSequence) {
            noMoreSplits = true;
            context.signalNoMoreElement();
        }
    }

    @Override
    public void close() {
        // The SDK owns its shared HTTP pool and offers no per-client close operation.
    }

    /**
     * Persist only the next unread sequence so an expired cursor is never restored.
     *
     * <p>A restored reader resolves a new cursor using the durable record sequence rather than
     * retaining the original cursor.
     */
    @Override
    protected byte[] snapshotStateToBytes(long checkpointId) {
        return ByteBuffer.allocate(Long.BYTES).putLong(nextSequence).array();
    }

    /**
     * Restore only offsets inside the configured range, including the completed boundary.
     *
     * <p>A checkpoint at the exclusive end completes without issuing a request past the last
     * record.
     */
    @Override
    protected void restoreState(byte[] restoredState) {
        if (restoredState.length != Long.BYTES) {
            throw new IllegalArgumentException("Invalid DataHub source checkpoint");
        }
        long restored = ByteBuffer.wrap(restoredState).getLong();
        if (restored < startSequence || restored > endSequence) {
            throw new IllegalArgumentException(
                    "DataHub checkpoint sequence is outside the configured range");
        }
        nextSequence = restored;
        cursor = null;
        noMoreSplits = false;
    }

    private static DatahubClient createClient(ReadonlyConfig options) {
        int timeout = options.get(TIMEOUT);
        return DatahubClientBuilder.newBuilder()
                .setDatahubConfig(
                        new DatahubConfig(
                                options.get(ENDPOINT),
                                new AliyunAccount(options.get(ACCESS_ID), options.get(ACCESS_KEY)),
                                false))
                .setHttpConfig(new HttpConfig().setConnTimeout(timeout).setReadTimeout(timeout))
                .build();
    }

    private Object[] projectFields(TupleRecordData tuple) {
        Object[] values = new Object[fieldPositions.length];
        for (int index = 0; index < values.length; index++) {
            Object value = tuple.getField(fieldPositions[index]);
            if (value != null && rowType.getFieldType(index).getSqlType() == SqlType.TIMESTAMP) {
                long micros = (Long) value;
                value =
                        LocalDateTime.ofEpochSecond(
                                Math.floorDiv(micros, 1_000_000L),
                                (int) Math.floorMod(micros, 1_000_000L) * 1000,
                                ZoneOffset.UTC);
            } else if (value instanceof BigDecimal) {
                DecimalType target = (DecimalType) rowType.getFieldType(index);
                BigDecimal decimal =
                        ((BigDecimal) value).setScale(target.getScale(), RoundingMode.UNNECESSARY);
                if (decimal.precision() > target.getPrecision()) {
                    throw new ArithmeticException(
                            "DataHub decimal exceeds field precision: "
                                    + rowType.getFieldName(index));
                }
                value = decimal;
            }
            values[index] = value;
        }
        return values;
    }

    private static boolean matches(FieldType remote, SqlType local) {
        return remote == FieldType.INTEGER
                ? local == SqlType.INT
                : remote.name().equals(local.name());
    }

    private IOException failure(String detail) {
        return new IOException(
                "DataHub "
                        + project
                        + "/"
                        + topic
                        + " shard "
                        + shard
                        + " at sequence "
                        + nextSequence
                        + ": "
                        + detail);
    }
}
