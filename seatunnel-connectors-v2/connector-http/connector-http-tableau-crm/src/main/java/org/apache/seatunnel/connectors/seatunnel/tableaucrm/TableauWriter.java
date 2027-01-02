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

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Buffers one checkpoint's validated CSV and stages it without requesting provider processing.
 *
 * <p>Only the committer can publish a complete receipt. Teardown never submits buffered data.
 */
final class TableauWriter implements SinkWriter<SeaTunnelRow, TableauUpload, TableauState> {
    private final TableauConfig options;
    private final String scope;
    private final TableauCsv csv;
    private final TableauHttp http;
    private final TableauApi api;
    private ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    private long accepted;
    private long pendingRows;
    private TableauUpload lastPrepared;
    private boolean failed;
    private volatile boolean closed;

    TableauWriter(TableauConfig options, SeaTunnelRowType schema, String scope, TableauState saved)
            throws IOException {
        this.options = options;
        this.scope = scope;
        csv = new TableauCsv(schema, options);
        http = new TableauHttp(options);
        api = new TableauApi(options, http);
        if (saved != null) {
            accepted = saved.accepted;
            lastPrepared = saved.pending;
        }
    }

    /**
     * Validates a row and retains it within the configured upload byte budget.
     *
     * <p>Cardinality is checked before any additional record could be included in an overwrite.
     */
    @Override
    public void write(SeaTunnelRow row) throws IOException {
        available();
        try {
            if (options.expectedRows != null && accepted >= options.expectedRows) {
                throw TableauHttp.failure("encode row", "input exceeds expected_rows");
            }
            byte[] encoded = csv.encode(row);
            if (buffer.size() + csv.header.length + encoded.length > options.maxUploadBytes) {
                throw TableauHttp.failure("encode row", "upload exceeds max_upload_bytes");
            }
            buffer.write(encoded);
            accepted++;
            pendingRows++;
        } catch (IOException invalid) {
            failed = true;
            throw invalid;
        }
    }

    /**
     * Fails schema evolution before a differently shaped row can reach the upload.
     *
     * <p>The native dataset metadata binds one ordered input schema for the entire job.
     */
    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        failed = true;
        throw TableauHttp.failure("schema change", "requires a fixed input schema and metadata");
    }

    /**
     * Requires the engine checkpoint protocol that separates staging from committing.
     *
     * <p>A generic close or unmanaged prepare cannot publish this dataset.
     */
    @Override
    public Optional<TableauUpload> prepareCommit() throws IOException {
        throw TableauHttp.failure("prepare upload", "requires a SeaTunnel Zeta checkpoint");
    }

    /**
     * Stages one complete receipt before the engine stores it.
     *
     * <p>An early overwrite barrier fails without creating a remote header. A previous pending
     * upload must finish before another upload on the same writer is staged.
     */
    @Override
    public Optional<TableauUpload> prepareCommit(long checkpointId) throws IOException {
        available();
        try {
            if (options.expectedRows != null && accepted != options.expectedRows) {
                throw TableauHttp.failure(
                        "prepare upload", "overwrite did not reach expected_rows");
            }
            if (pendingRows == 0L) {
                return Optional.empty();
            }
            if (lastPrepared != null && !lastPrepared.completed) {
                api.waitForPrevious(lastPrepared);
            }
            lastPrepared = api.stage(csv, buffer, pendingRows, scope, accepted - pendingRows);
            buffer = new ByteArrayOutputStream();
            pendingRows = 0L;
            return Optional.of(lastPrepared);
        } catch (IOException invalid) {
            failed = true;
            throw invalid;
        }
    }

    /**
     * Persists only a completed staging receipt, including every acknowledged part ID.
     *
     * <p>Reads from a restored writer cannot authorize an orphaned staging attempt.
     */
    @Override
    public List<TableauState> snapshotState(long checkpointId) throws IOException {
        available();
        if (pendingRows != 0) {
            throw TableauHttp.failure("checkpoint upload", "cannot snapshot data before staging");
        }
        return List.of(new TableauState(scope, accepted, lastPrepared));
    }

    /**
     * Stops further I/O on a failed preparation without editing remote staging records.
     *
     * <p>Incomplete provider objects can later be inspected by the dataset owner.
     */
    @Override
    public void abortPrepare() {
        close();
    }

    /**
     * Cancels the writer's active request and closes its connection pool.
     *
     * <p>Only a completed engine checkpoint invokes provider processing.
     */
    @Override
    public void close() {
        closed = true;
        http.close();
    }

    private void available() throws IOException {
        if (closed || failed) {
            throw TableauHttp.failure("writer", "writer is stopped after close or failure");
        }
    }
}
