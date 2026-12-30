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

package org.apache.seatunnel.connectors.seatunnel.hudi.source;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiConnectorException;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiErrorCode;
import org.apache.seatunnel.connectors.seatunnel.hudi.util.HudiAuthenticationContext;

import org.apache.avro.Schema;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hudi.avro.AvroSchemaUtils;
import org.apache.hudi.avro.HoodieAvroUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.CloseableMappingIterator;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.io.hadoop.HoodieAvroParquetReader;
import org.apache.hudi.storage.HoodieStorageUtils;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;

import java.io.IOException;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.function.Supplier;

/** Reads the assigned base files one after the other. */
public class HudiSourceReader implements SourceReader<SeaTunnelRow, HudiSourceSplit> {

    private static final int BATCH_SIZE = 1024;
    private static final long WAIT_FOR_SPLITS_MS = 100L;

    private final Context context;
    private final Supplier<HudiAuthenticationContext> authenticationFactory;
    private final HudiSnapshot snapshot;
    private final Schema schema;
    private final SeaTunnelRowType rowType;
    private final String tableId;
    private final Deque<HudiSourceSplit> splits = new ConcurrentLinkedDeque<>();
    private volatile boolean noMoreSplits;
    private HudiAuthenticationContext authentication;

    public HudiSourceReader(
            Context context,
            Supplier<HudiAuthenticationContext> authenticationFactory,
            HudiSnapshot snapshot) {
        this.context = context;
        this.authenticationFactory = authenticationFactory;
        this.snapshot = snapshot;
        this.schema = snapshot.getSchema();
        this.rowType = snapshot.getCatalogTable().getSeaTunnelRowType();
        this.tableId = snapshot.getCatalogTable().getTablePath().toString();
    }

    @Override
    public void open() {
        authentication = authenticationFactory.get();
    }

    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        synchronized (output.getCheckpointLock()) {
            HudiSourceSplit split = splits.poll();
            if (split != null) {
                snapshot.checkSchema(split.getSchemaFingerprint());
                // A checkpoint sees either the whole split or none of it.
                read(split, output);
                return;
            }
            if (noMoreSplits && splits.isEmpty()) {
                context.signalNoMoreElement();
                return;
            }
        }
        Thread.sleep(WAIT_FOR_SPLITS_MS);
    }

    private void read(HudiSourceSplit split, Collector<SeaTunnelRow> output) {
        try {
            HoodieAvroParquetReader fileReader =
                    execute(() -> createFileReader(split.getFilePath()));
            try {
                ClosableIterator<IndexedRecord> records =
                        execute(() -> createRecordIterator(fileReader));
                List<SeaTunnelRow> rows;
                // Only the file access runs with the table identity. The rows are emitted by the
                // calling thread, which holds the checkpoint lock.
                while (!(rows = execute(() -> readBatch(records))).isEmpty()) {
                    rows.forEach(output::collect);
                }
            } finally {
                execute(
                        () -> {
                            fileReader.close();
                            return null;
                        });
            }
        } catch (RuntimeException e) {
            throw new HudiConnectorException(
                    HudiErrorCode.READ_TABLE_FAILED,
                    String.format(
                            "Failed to read base file %s of Hudi table %s. If the file does not"
                                    + " exist any more, retain more commits in the Hudi cleaner.",
                            split.getFilePath(), tableId),
                    e);
        }
    }

    private <T> T execute(PrivilegedExceptionAction<T> action) {
        return authentication.execute(action, HudiSource::describeFailure);
    }

    private HoodieAvroParquetReader createFileReader(String filePath) {
        StoragePath path = new StoragePath(filePath);
        StorageConfiguration<?> configuration =
                HadoopFSUtils.getStorageConfWithCopy(authentication.getConfiguration());
        return new HoodieAvroParquetReader(
                HoodieStorageUtils.getStorage(path, configuration), path);
    }

    /**
     * Returns the records in the table schema, which is the same thing that Hudi does on merges.
     */
    private ClosableIterator<IndexedRecord> createRecordIterator(HoodieAvroParquetReader reader)
            throws IOException {
        Schema fileSchema = reader.getSchema();
        if (AvroSchemaUtils.isStrictProjectionOf(fileSchema, schema)) {
            return reader.getIndexedRecordIterator(schema, schema);
        }
        // The file was written before columns were added or their types were widened.
        return new CloseableMappingIterator<>(
                reader.getIndexedRecordIterator(fileSchema, fileSchema),
                record -> HoodieAvroUtils.rewriteRecordWithNewSchema(record, schema));
    }

    private List<SeaTunnelRow> readBatch(ClosableIterator<IndexedRecord> records) {
        List<SeaTunnelRow> rows = new ArrayList<>(BATCH_SIZE);
        while (rows.size() < BATCH_SIZE && records.hasNext()) {
            SeaTunnelRow row = AvroToRowConverter.convertRow(rowType, schema, records.next());
            row.setTableId(tableId);
            rows.add(row);
        }
        return rows;
    }

    @Override
    public List<HudiSourceSplit> snapshotState(long checkpointId) {
        return new ArrayList<>(splits);
    }

    @Override
    public void addSplits(List<HudiSourceSplit> newSplits) {
        splits.addAll(newSplits);
    }

    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    @Override
    public void close() {
        if (authentication != null) {
            authentication.close(() -> null);
        }
    }
}
