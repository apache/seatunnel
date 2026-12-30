/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.hbase.source;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.seatunnel.shade.com.google.common.base.Preconditions;
import org.apache.seatunnel.shade.com.google.common.collect.Iterators;
import org.apache.seatunnel.shade.com.google.common.collect.PeekingIterator;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.hbase.client.HbaseClient;
import org.apache.seatunnel.connectors.seatunnel.hbase.config.HbaseParameters;
import org.apache.seatunnel.connectors.seatunnel.hbase.format.HBaseDeserializationFormat;

import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.stream.Collectors;

@Slf4j
public class HbaseSourceReader implements SourceReader<SeaTunnelRow, HbaseSourceSplit> {
    private static final String ROW_KEY = "rowkey";
    private final Deque<HbaseSourceSplit> sourceSplits = new ConcurrentLinkedDeque<>();

    private final Context context;
    private final SeaTunnelRowType seaTunnelRowType;
    // Column references only depend on the declared row type, so they are resolved once here
    // instead of once per row in the read loop. A null entry marks the row key field.
    private final String[] fieldNames;
    private final byte[][] columnFamilies;
    private final byte[][] columnQualifiers;
    private volatile boolean noMoreSplit = false;
    private final HbaseClient hbaseClient;

    private HbaseParameters hbaseParameters;
    private final List<String> columnNames;

    private HBaseDeserializationFormat hbaseDeserializationFormat =
            new HBaseDeserializationFormat();

    public HbaseSourceReader(
            HbaseParameters hbaseParameters, Context context, SeaTunnelRowType seaTunnelRowType) {
        this(
                hbaseParameters,
                context,
                seaTunnelRowType,
                HbaseClient.createInstance(hbaseParameters));
    }

    @VisibleForTesting
    HbaseSourceReader(
            HbaseParameters hbaseParameters,
            Context context,
            SeaTunnelRowType seaTunnelRowType,
            HbaseClient hbaseClient) {
        this.hbaseParameters = hbaseParameters;
        this.context = context;
        this.seaTunnelRowType = seaTunnelRowType;
        this.fieldNames = seaTunnelRowType.getFieldNames();

        this.columnNames =
                Arrays.stream(fieldNames)
                        .filter(name -> !ROW_KEY.equals(name))
                        .collect(Collectors.toList());
        this.columnFamilies = new byte[fieldNames.length][];
        this.columnQualifiers = new byte[fieldNames.length][];
        for (int i = 0; i < fieldNames.length; i++) {
            String columnName = fieldNames[i];
            if (ROW_KEY.equals(columnName)) {
                continue;
            }
            // Split once and use the same tokens for validation, the scan projection and the
            // Result lookup. Deriving the qualifier with substring() instead would keep a trailing
            // separator (accepted by the one-argument split) and silently miss the cell.
            String[] tokens = columnName.split(":");
            Preconditions.checkArgument(
                    tokens.length == 2,
                    "Invalid column names, it should be [ColumnFamily:Column] format");
            this.columnFamilies[i] = tokens[0].trim().getBytes(StandardCharsets.UTF_8);
            this.columnQualifiers[i] = tokens[1].trim().getBytes(StandardCharsets.UTF_8);
        }
        this.hbaseClient = hbaseClient;
    }

    @Override
    public void open() throws Exception {
        // do nothing
    }

    @Override
    public void close() throws IOException {
        if (this.hbaseClient != null) {
            try {
                this.hbaseClient.close();
            } catch (Exception e) {
                throw new IOException("Failed to close HBase connection.", e);
            }
            log.info("Current HBase connection is closed.");
        }
    }

    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        synchronized (output.getCheckpointLock()) {
            final HbaseSourceSplit split = sourceSplits.poll();
            if (Objects.nonNull(split)) {
                // read logic
                try (ResultScanner scanner =
                        hbaseClient.scan(split, hbaseParameters, this.columnNames)) {
                    PeekingIterator<Result> results = Iterators.peekingIterator(scanner.iterator());
                    while (results.hasNext()) {
                        Result result = readRow(results);
                        SeaTunnelRow seaTunnelRow =
                                hbaseDeserializationFormat.deserialize(
                                        convertRawRow(result), seaTunnelRowType);
                        output.collect(seaTunnelRow);
                    }
                }
            } else if (noMoreSplit && sourceSplits.isEmpty()) {
                // signal to the source that we have reached the end of the data.
                log.info("Closed the bounded Hbase source");
                context.signalNoMoreElement();
            } else {
                log.warn("Waiting for Hbase split, sleeping 1s");
                Thread.sleep(1000L);
            }
        }
    }

    private static Result readRow(PeekingIterator<Result> results) throws IOException {
        Result first = results.next();
        if (!first.mayHaveMoreCellsInRow()) {
            return first;
        }

        // A full batch can be the last one for this row. Peek before consuming the next key.
        List<Result> batches = new ArrayList<>();
        batches.add(first);
        while (results.hasNext() && Arrays.equals(first.getRow(), results.peek().getRow())) {
            Result next = results.next();
            batches.add(next);
            if (!next.mayHaveMoreCellsInRow()) {
                break;
            }
        }
        return Result.createCompleteResult(batches);
    }

    private byte[][] convertRawRow(Result result) {
        byte[][] rawRow = new byte[fieldNames.length][];
        for (int i = 0; i < fieldNames.length; ++i) {
            try {
                // handle rowkey column
                if (columnFamilies[i] == null) {
                    rawRow[i] = result.getRow();
                } else {
                    rawRow[i] = result.getValue(columnFamilies[i], columnQualifiers[i]);
                }
            } catch (Exception e) {
                log.error(
                        "Cannot read data from {}, reason: \n", this.hbaseParameters.getTable(), e);
            }
        }
        return rawRow;
    }

    @Override
    public List<HbaseSourceSplit> snapshotState(long checkpointId) {
        return new ArrayList<>(sourceSplits);
    }

    @Override
    public void addSplits(List<HbaseSourceSplit> splits) {
        sourceSplits.addAll(splits);
    }

    @Override
    public void handleNoMoreSplits() {
        noMoreSplit = true;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {}
}
