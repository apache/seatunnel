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

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Single-writer Convex destination for ordered mutations and checkpointed setup.
 *
 * <p>The checkpoint scope binds the writer to its table and configured mutation mode.
 */
final class ConvexSink implements SeaTunnelSink<SeaTunnelRow, ConvexWriterState, Void, Void> {
    private static final long serialVersionUID = 1L;

    private final ConvexSinkOptions options;
    private final CatalogTable catalogTable;
    private final SeaTunnelRowType schema;

    ConvexSink(ConvexSinkOptions options, CatalogTable catalogTable) {
        this.catalogTable = catalogTable;
        this.options = options;
        this.schema = catalogTable.getSeaTunnelRowType();
        ConvexDocument.validate(schema, options);
    }

    /** Returns the factory-provided catalog schema used by the writer and sink metrics. */
    @Override
    public Optional<CatalogTable> getWriteCatalogTable() {
        return Optional.ofNullable(catalogTable);
    }

    @Override
    public String getPluginName() {
        return "Convex";
    }

    /**
     * Binds one writer to the declared target and preserves the job's input order.
     *
     * <p>Restricting parallelism prevents within-job reordering of changes to one key.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, ConvexWriterState> createWriter(
            SinkWriter.Context context) throws IOException {
        return restoreWriter(context, List.of());
    }

    /**
     * Validates checkpoint scope before opening a client or touching the target.
     *
     * <p>An acknowledgement belonging to another deployment or generation cannot authorize this
     * writer.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, ConvexWriterState> restoreWriter(
            SinkWriter.Context context, List<ConvexWriterState> states) throws IOException {
        if (context.getNumberOfParallelSubtasks() != 1 || states.size() > 1) {
            throw new IOException("Convex sink requires a single ordered writer");
        }
        String scope = options.checkpointScope(schema.toString());
        ConvexWriterState restored = states.isEmpty() ? null : states.get(0);
        if (restored != null && !scope.equals(restored.scope)) {
            throw new IOException(
                    "Convex sink checkpoint target, mode, generation or input schema changed");
        }
        return new ConvexWriter(options, schema, scope, restored != null && restored.initialized);
    }

    @Override
    public Optional<Serializer<ConvexWriterState>> getWriterStateSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }
}
