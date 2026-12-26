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
package org.apache.seatunnel.connectors.seatunnel.databrickslakehouse;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseSchema.Operation;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.Batch;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.File;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.State;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Stages bounded immutable files in source order without changing the destination table.
 *
 * <p>The aggregate committer is the only owner of Delta SQL mutations.
 */
final class LakehouseWriter implements SinkWriter<SeaTunnelRow, Batch, State> {
    private final LakehouseConfig config;
    private final LakehouseSchema schema;
    private final String scope;
    private final int writer;
    private final int parallelism;
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private final Set<String> keysInFile = new HashSet<>();
    private final List<File> files = new ArrayList<>();
    private LakehouseApi api;
    private String beforeKey;
    private long sequence;
    private int rows;

    LakehouseWriter(
            LakehouseConfig config, LakehouseSchema schema, Context context, List<State> restored)
            throws IOException {
        this.config = config;
        this.schema = schema;
        scope = config.scope(schema.scopeLayout);
        writer = context.getIndexOfSubtask();
        parallelism = context.getNumberOfParallelSubtasks();
        if (writer < 0
                || writer >= parallelism
                || parallelism > 10000
                || config.merge && parallelism != 1) {
            throw new LakehouseException("ordered merge requires sink parallelism 1");
        }
        if (!restored.isEmpty()) {
            if (restored.size() != 1) {
                throw new LakehouseException("invalid restored writer state count");
            }
            State state = restored.get(0);
            if (state == null
                    || !scope.equals(state.scope)
                    || writer != state.writer
                    || parallelism != state.parallelism
                    || state.sequence < 0
                    || state.beforeKey != null
                            && (!config.merge
                                    || schema.usesOperationColumn()
                                    || !LakehouseConfig.hashValue(state.beforeKey))) {
                throw new LakehouseException(
                        "restored writer scope, position or parallelism changed");
            }
            sequence = state.sequence;
            beforeKey = state.beforeKey;
        }
    }

    /**
     * Validates a row and stages the preceding file when adding it would break a bound.
     *
     * <p>Each merge file has at most one operation for any composite key.
     */
    @Override
    public void write(SeaTunnelRow row) throws IOException {
        if (row == null) {
            throw new LakehouseException("source returned a null row");
        }
        if (!config.merge && row.getRowKind() != RowKind.INSERT) {
            throw new LakehouseException("append accepts INSERT rows only");
        }
        String key = config.merge ? schema.key(row) : null;
        if (config.merge && !schema.usesOperationColumn()) {
            if (beforeKey != null) {
                if (row.getRowKind() != RowKind.UPDATE_AFTER || !beforeKey.equals(key)) {
                    throw new LakehouseException(
                            "CDC update preimage requires a matching after-image key; use explicit DELETE and UPSERT for a changed key");
                }
                beforeKey = null;
            } else if (row.getRowKind() == RowKind.UPDATE_BEFORE) {
                beforeKey = key;
                return;
            }
        }
        Operation action = schema.operation(row);
        byte[] line = schema.encode(row, action);
        if (line.length > config.bytes) {
            throw new LakehouseException("row exceeds batch_bytes");
        }
        if (rows >= config.rows
                || line.length > config.bytes - bytes.size()
                || key != null && keysInFile.contains(key)) {
            flush();
        }
        bytes.write(line);
        if (key != null) {
            keysInFile.add(key);
        }
        ++rows;
    }

    private void flush() throws IOException {
        if (rows == 0) {
            return;
        }
        if (files.size() >= config.maxFiles || sequence == Long.MAX_VALUE) {
            throw new LakehouseException(
                    "writer exceeds max_files_per_checkpoint or file sequence limit");
        }
        if (api == null) {
            api = new LakehouseApi(config);
        }
        byte[] data = bytes.toByteArray();
        String identity = LakehouseWrite.identity(config, scope, writer, sequence);
        api.putFile(identity + ".json", data, api.deadline());
        files.add(new File(writer, sequence, LakehouseConfig.hash(data), data.length, rows));
        ++sequence;
        rows = 0;
        bytes.reset();
        keysInFile.clear();
    }

    /**
     * Seals staged file identities for the engine coordinator.
     *
     * <p>Empty checkpoints carry no SQL work.
     */
    @Override
    public Optional<Batch> prepareCommit() throws IOException {
        flush();
        if (files.isEmpty()) {
            return Optional.empty();
        }
        Batch batch = new Batch(scope, files);
        files.clear();
        return Optional.of(batch);
    }

    /**
     * Saves the next deterministic sequence after the pre-commit barrier.
     *
     * <p>A preimage may be paired after restoring the following source operation.
     */
    @Override
    public List<State> snapshotState(long checkpointId) {
        return List.of(new State(scope, writer, parallelism, sequence, beforeKey));
    }

    /**
     * Rejects an in-flight schema mutation before staging additional records.
     *
     * <p>Native additive evolution uses the catalog schema supplied to a new job.
     */
    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        throw new LakehouseException("an in-flight schema change requires a new job schema");
    }

    @Override
    public void abortPrepare() {
        // Uploaded files remain available for reconciliation after a failed checkpoint.
    }

    /**
     * Discards only local uncommitted buffers and closes the workspace transport.
     *
     * <p>Close can also run on failure. It neither submits SQL nor purges workspace files.
     */
    @Override
    public void close() {
        bytes.reset();
        keysInFile.clear();
        files.clear();
        if (api != null) {
            api.close();
        }
    }
}
