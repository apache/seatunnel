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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import java.util.Optional;

/**
 * Writes SeaTunnel inserts to a native InfluxDB 2.x bucket.
 *
 * <p>Each subtask holds an independent point batch and HTTP client.
 */
public final class InfluxDBV2Sink implements SeaTunnelSink<SeaTunnelRow, Void, Void, Void> {
    private static final long serialVersionUID = 1L;
    static final String IDENTIFIER = "InfluxDBV2";

    private final InfluxV2Config config;
    private final CatalogTable catalogTable;
    private final SeaTunnelRowType rowType;

    InfluxDBV2Sink(ReadonlyConfig options, CatalogTable upstream) {
        catalogTable = upstream;
        config = new InfluxV2Config(options);
        rowType = upstream == null ? null : upstream.getSeaTunnelRowType();
        new InfluxV2Point(config, rowType);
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
     * Creates a subtask writer after validation against the upstream catalog schema.
     *
     * <p>No network request is made until the writer has a point to submit.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, Void> createWriter(SinkWriter.Context context) {
        return new InfluxV2Writer(config, rowType, context);
    }
}
