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

package org.apache.seatunnel.connectors.seatunnel.convex;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Flushes ordered, bounded mutation batches before checkpoint acknowledgement.
 *
 * <p>Pending records belong to the engine task thread. Close only cancels the client, so it can
 * interrupt an outstanding request without waiting for that thread.
 */
final class ConvexWriter implements SinkWriter<SeaTunnelRow, Void, ConvexWriterState> {
    private final ConvexSinkOptions options;
    private final String scope;
    private final ConvexTransport transport;
    private final ConvexTarget target;
    private final ConvexDocument document;
    private final List<String> batch = new ArrayList<>();

    private int bytes = 2;
    private boolean initialized;
    private boolean failed;
    private volatile boolean closed;

    ConvexWriter(
            ConvexSinkOptions options, SeaTunnelRowType schema, String scope, boolean initialized)
            throws ConvexReadException {
        this.options = options;
        this.scope = scope;
        this.initialized = initialized;
        transport = new ConvexTransport(options.connection);
        target = new ConvexTarget(options, transport);
        document = new ConvexDocument(options, schema);
    }

    /**
     * Validates the incoming row before any provider initialization for its batch.
     *
     * <p>A malformed row fails before it can be included in a provider request.
     */
    @Override
    public void write(SeaTunnelRow row) throws IOException {
        available();
        try {
            String record = document.encode(row);
            int length = ConvexDocument.bytes(record);
            if (bytes + length + 1 > ConvexSinkOptions.MAX_BATCH_BYTES) {
                flushBatch();
            }
            bytes += length + (batch.isEmpty() ? 0 : 1);
            batch.add(record);
            if (batch.size() >= options.batchSize) {
                flushBatch();
            }
        } catch (ConvexReadException failure) {
            failed = true;
            throw failure;
        } catch (InterruptedException interrupted) {
            throw interrupted();
        }
    }

    /**
     * Acknowledges native setup and persistently flushes the full batch before the checkpoint.
     *
     * <p>An empty input can still be an intentional overwrite of its exclusive target.
     */
    @Override
    public Optional<Void> prepareCommit() throws IOException {
        available();
        try {
            initialize();
            flushBatch();
        } catch (ConvexReadException failure) {
            failed = true;
            throw failure;
        } catch (InterruptedException interrupted) {
            throw interrupted();
        }
        return Optional.empty();
    }

    /**
     * Saves only acknowledged lifecycle state. An unflushed record cannot be checkpointed.
     *
     * <p>An unflushed batch has no durable acknowledgement and cannot be checkpointed.
     */
    @Override
    public List<ConvexWriterState> snapshotState(long checkpointId) throws IOException {
        available();
        if (!batch.isEmpty()) {
            throw new IOException(
                    "Convex checkpoint attempted before pending mutations were acknowledged");
        }
        return List.of(new ConvexWriterState(scope, initialized));
    }

    /**
     * Prevents subsequent calls from repeating an aborted prepare or its possible side effects.
     *
     * <p>A failed prepare can have provider side effects before the caller sees an error.
     */
    @Override
    public void abortPrepare() {
        close();
    }

    /**
     * Cancels in-flight I/O and discards the writer's ability to send buffered rows.
     *
     * <p>Closing an aborted task never flushes pending changes to the destination.
     */
    @Override
    public void close() {
        closed = true;
        transport.close();
    }

    private void initialize() throws ConvexReadException, InterruptedException {
        if (!initialized) {
            target.initialize();
            initialized = true;
        }
    }

    private void flushBatch() throws ConvexReadException, InterruptedException {
        if (!batch.isEmpty()) {
            initialize();
            target.write("[" + String.join(",", batch) + "]");
            batch.clear();
            bytes = 2;
        }
    }

    private void available() throws IOException {
        if (closed || failed) {
            throw new IOException(
                    "Convex writer cannot issue further mutations after close or failure");
        }
    }

    private IOException interrupted() {
        failed = true;
        Thread.currentThread().interrupt();
        return new IOException("Convex writer was interrupted before acknowledgement");
    }
}
