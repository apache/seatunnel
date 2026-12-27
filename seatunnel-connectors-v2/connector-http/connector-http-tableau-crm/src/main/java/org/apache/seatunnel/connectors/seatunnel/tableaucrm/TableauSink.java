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

package org.apache.seatunnel.connectors.seatunnel.tableaucrm;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.constants.JobMode;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Binds CRM Analytics staging and processing to the same ordered SeaTunnel sink.
 *
 * <p>Overwrite treats the configured row count as the complete dataset framing contract.
 */
final class TableauSink implements SeaTunnelSink<SeaTunnelRow, TableauState, TableauUpload, Void> {
    private static final long serialVersionUID = 1L;
    static final String NAME = "TableauCRM";
    private final TableauConfig config;
    private final CatalogTable catalogTable;
    private final SeaTunnelRowType schema;
    private String scope;

    TableauSink(TableauConfig config, CatalogTable catalogTable) {
        this.catalogTable = catalogTable;
        this.config = config;
        this.schema = catalogTable.getSeaTunnelRowType();
        new TableauCsv(schema, config);
    }

    /** Returns the factory-provided catalog schema used by the writer and sink metrics. */
    @Override
    public Optional<CatalogTable> getWriteCatalogTable() {
        return Optional.ofNullable(catalogTable);
    }

    @Override
    public String getPluginName() {
        return NAME;
    }

    /**
     * Binds the connector to its engine job identity before any remote access.
     *
     * <p>Periodic checkpoints cannot frame a complete declared overwrite.
     */
    @Override
    public void setJobContext(JobContext context) {
        if (config.operation == TableauConfig.Operation.OVERWRITE
                && (context.getJobMode() != JobMode.BATCH || context.isEnableCheckpoint())) {
            throw TableauConfig.invalid(
                    TableauSinkOptions.ROWS,
                    "OVERWRITE requires BATCH without a periodic checkpoint interval");
        }
        scope = config.scope(schema.toString(), context.getJobId());
    }

    /**
     * Creates the single writer for one ordered destination dataset.
     *
     * <p>An empty starting state has no remote upload ownership.
     */
    @Override
    public SinkWriter<SeaTunnelRow, TableauUpload, TableauState> createWriter(
            SinkWriter.Context context) throws IOException {
        return restoreWriter(context, List.of());
    }

    /**
     * Verifies durable state and reconciles only the acknowledged previous upload.
     *
     * <p>Rejected job configuration and invalid identities fail before provider requests.
     */
    @Override
    public SinkWriter<SeaTunnelRow, TableauUpload, TableauState> restoreWriter(
            SinkWriter.Context context, List<TableauState> states) throws IOException {
        if (scope == null || context.getNumberOfParallelSubtasks() != 1 || states.size() > 1) {
            throw TableauHttp.failure(
                    "create writer", "requires one ordered SeaTunnel Zeta writer");
        }
        TableauState saved = states.isEmpty() ? null : states.get(0);
        if (saved != null) {
            if (!scope.equals(saved.scope)
                    || saved.accepted < 0L
                    || saved.pending == null && saved.accepted != 0L
                    || saved.pending != null
                            && (saved.pending.rows > saved.accepted
                                    || saved.pending.startRow
                                            != saved.accepted - saved.pending.rows)
                    || config.expectedRows != null
                            && saved.accepted != config.expectedRows
                            && saved.accepted != 0L) {
                throw TableauHttp.failure(
                        "restore writer", "checkpoint scope or row count changed");
            }
            if (saved.pending != null) {
                new TableauCommitter(config, scope).recover(saved.pending);
            }
        }
        return new TableauWriter(config, schema, scope, saved);
    }

    @Override
    public Optional<SinkCommitter<TableauUpload>> createCommitter() throws IOException {
        if (scope == null) {
            throw TableauHttp.failure("create committer", "SeaTunnel job scope is missing");
        }
        return Optional.of(new TableauCommitter(config, scope));
    }

    @Override
    public Optional<Serializer<TableauState>> getWriterStateSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    @Override
    public Optional<Serializer<TableauUpload>> getCommitInfoSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }
}
