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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.Batch;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.State;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Sends SeaTunnel rows to a Unity Catalog Delta table through staged commits.
 *
 * <p>Source data is staged by writers, while acknowledged file manifests are published by a
 * coordinator.
 */
public final class DatabricksLakehouseSink
        implements SeaTunnelSink<SeaTunnelRow, State, Batch, Batch> {
    private static final long serialVersionUID = 1L;
    static final String IDENTIFIER = "DatabricksLakehouse";

    private final LakehouseConfig config;
    private final LakehouseSchema schema;
    private final CatalogTable catalogTable;

    DatabricksLakehouseSink(ReadonlyConfig options, CatalogTable upstream) {
        catalogTable = upstream;
        config = new LakehouseConfig(options);
        SeaTunnelRowType input = upstream == null ? null : upstream.getSeaTunnelRowType();
        schema = new LakehouseSchema(config, input);
    }

    @Override
    public String getPluginName() {
        return IDENTIFIER;
    }

    /** Returns the factory-provided catalog schema used by the writer and sink metrics. */
    @Override
    public Optional<CatalogTable> getWriteCatalogTable() {
        return Optional.ofNullable(catalogTable);
    }

    /**
     * Creates an isolated writer with no workspace side effects before receiving data.
     *
     * <p>The writer stages exact file bytes for the next checkpoint.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Batch, State> createWriter(SinkWriter.Context context)
            throws IOException {
        return new LakehouseWriter(config, schema, context, List.of());
    }

    /**
     * Restores the stable per-writer file sequence and any pending CDC preimage.
     *
     * <p>Scope or parallelism changes fail before the workspace is contacted.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Batch, State> restoreWriter(
            SinkWriter.Context context, List<State> states) throws IOException {
        return new LakehouseWriter(config, schema, context, states);
    }

    @Override
    public Optional<SinkAggregatedCommitter<Batch, Batch>> createAggregatedCommitter() {
        return Optional.of(new LakehouseCommitter(config, schema));
    }

    @Override
    public Optional<Serializer<State>> getWriterStateSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    @Override
    public Optional<Serializer<Batch>> getCommitInfoSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    @Override
    public Optional<Serializer<Batch>> getAggregatedCommitInfoSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }
}
