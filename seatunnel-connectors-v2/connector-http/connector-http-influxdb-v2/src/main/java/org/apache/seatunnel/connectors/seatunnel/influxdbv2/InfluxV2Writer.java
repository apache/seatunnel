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
package org.apache.seatunnel.connectors.seatunnel.influxdbv2;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.Optional;

/**
 * Batches typed points and flushes them at size, timer, and checkpoint boundaries.
 *
 * <p>A failed remote batch is sticky because its outcome may be partial or unknown.
 */
final class InfluxV2Writer implements SinkWriter<SeaTunnelRow, Void, Void>, AutoCloseable {
    private final InfluxV2Config config;
    private final InfluxV2Point projection;
    private final InfluxV2Http http;
    private final InfluxV2Api api;
    // Encoded UTF-8 points keep the same identity through a retry of this batch.
    private final ByteArrayOutputStream buffered;
    private volatile boolean closed;
    private int rows;
    // A later timer or checkpoint must still fail if a row error policy observed the first error.
    private IOException failedBatch;

    InfluxV2Writer(InfluxV2Config config, SeaTunnelRowType rowType, Context context) {
        this.config = config;
        projection = new InfluxV2Point(config, rowType);
        http = new InfluxV2Http(config);
        api = new InfluxV2Api(config, http);
        buffered = new ByteArrayOutputStream(Math.min(8192, config.batchBytes));
        context.enableDeferredTerminalWriteOutcomes();
        context.registerFlushAction(this::flush);
    }

    /**
     * Validates one row before touching the original batch or starting an HTTP request.
     *
     * <p>The encoded timestamp remains stable on an in-process retry.
     */
    @Override
    public synchronized void write(SeaTunnelRow row) throws IOException {
        requireWritable();
        byte[] point = projection.encode(row, Instant.now());
        if (point.length > config.batchBytes - buffered.size()) {
            flush();
        }
        buffered.write(point, 0, point.length);
        ++rows;
        if (rows == config.batchRows || buffered.size() == config.batchBytes) {
            flush();
        }
    }

    /**
     * Acknowledges the pending batch before the engine snapshots the upstream position.
     *
     * <p>The native API has no transaction to commit after a checkpoint.
     */
    @Override
    public Optional<Void> prepareCommit() throws IOException {
        flush();
        return Optional.empty();
    }

    /**
     * Stops the writer and discards unsubmitted bytes after an aborted prepare.
     *
     * <p>Already accepted remote writes cannot be rolled back.
     */
    @Override
    public void abortPrepare() {
        close();
    }

    /**
     * Rejects schema changes once the native projection has been selected.
     *
     * <p>A changed field type would require a new writer configuration.
     */
    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        throw new InfluxV2Exception("input schema changes are unsupported");
    }

    /**
     * Cancels a running exchange before waiting for the buffer lock.
     *
     * <p>Close may run after a job failure or cancellation, so it never sends buffered data.
     */
    @Override
    public void close() {
        closed = true;
        http.close();
        synchronized (this) {
            buffered.reset();
            rows = 0;
        }
    }

    private synchronized void flush() throws IOException {
        requireWritable();
        if (rows == 0) {
            return;
        }
        try {
            api.write(buffered.toByteArray());
        } catch (IOException error) {
            failedBatch = error;
            throw error;
        }
        buffered.reset();
        rows = 0;
    }

    private void requireWritable() throws IOException {
        if (failedBatch != null) {
            throw failedBatch;
        }
        if (closed || Thread.currentThread().isInterrupted()) {
            throw new InfluxV2Exception("writer was cancelled");
        }
    }
}
