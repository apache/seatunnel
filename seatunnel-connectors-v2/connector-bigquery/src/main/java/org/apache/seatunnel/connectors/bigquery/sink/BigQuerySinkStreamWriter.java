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

package org.apache.seatunnel.connectors.bigquery.sink;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.bigquery.convert.BigQuerySerializer;
import org.apache.seatunnel.connectors.bigquery.sink.committer.BigQueryCommitInfo;
import org.apache.seatunnel.connectors.bigquery.sink.writer.BigQueryStreamWriter;
import org.apache.seatunnel.connectors.bigquery.sink.writer.BigQueryWriter;

import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;

import java.util.Optional;

public class BigQuerySinkStreamWriter extends AbstractBigQuerySinkWriter {
    public static final String STREAMING = "streaming";

    public BigQuerySinkStreamWriter(
            ReadonlyConfig readOnlyConfig, BigQuerySerializer serializer, TableSchema tableSchema) {
        super(readOnlyConfig, serializer, tableSchema);
    }

    public BigQuerySinkStreamWriter(
            ReadonlyConfig readOnlyConfig,
            BigQueryWriter streamWriter,
            BigQuerySerializer serializer,
            TableSchema tableSchema,
            BigQueryWriteClient client) {
        super(readOnlyConfig, streamWriter, serializer, tableSchema, client);
    }

    @Override
    protected BigQueryWriter openStreamWriter() {
        return BigQueryStreamWriter.of(client, config);
    }

    /**
     * Returns the position of the column that the multi-table sink routes rows by when it runs
     * several writers of this table. Each writer appends through its own connection, and BigQuery
     * orders the {@code UPSERT} and {@code DELETE} records of one primary key by the time it
     * ingests them unless a higher sequence number decides, so all changes of one key have to go
     * through the same writer.
     *
     * <p>It is the first column of the schema primary key, looked up in the current schema so that
     * it follows a column added before it.
     *
     * @return the column position, or empty when the schema has no primary key
     */
    @Override
    public Optional<Integer> primaryKey() {
        if (tableSchema == null) {
            return Optional.empty();
        }
        PrimaryKey primaryKey = tableSchema.getPrimaryKey();
        if (primaryKey == null
                || primaryKey.getColumnNames() == null
                || primaryKey.getColumnNames().isEmpty()) {
            return Optional.empty();
        }
        int index =
                tableSchema
                        .toPhysicalRowDataType()
                        .indexOf(primaryKey.getColumnNames().get(0), false);
        return index > -1 ? Optional.of(index) : Optional.empty();
    }

    @Override
    public void write(SeaTunnelRow element) {
        buffer.put(serializer.convert(element, true));

        if (buffer.length() >= batchSize) {
            flush();
        }
    }

    @Override
    public Optional<BigQueryCommitInfo> prepareCommit() {
        flush();
        return Optional.empty();
    }

    @Override
    public void abortPrepare() {}
}
