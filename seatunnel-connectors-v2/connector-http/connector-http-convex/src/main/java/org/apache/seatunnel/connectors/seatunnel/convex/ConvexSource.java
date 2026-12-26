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

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.List;
import java.util.Map;

/**
 * Reads a Convex snapshot and optionally follows the native document change feed.
 *
 * <p>All resource rows share a fixed envelope and retain their complete response object.
 */
public final class ConvexSource
        implements SeaTunnelSource<SeaTunnelRow, ConvexSplit, ConvexEnumerator.Snapshot> {
    private static final long serialVersionUID = 1L;
    static final String NAME = "Convex";

    private final ConvexSourceOptions options;
    private final CatalogTable table;

    ConvexSource(ConvexSourceOptions options) {
        this.options = options;
        TableSchema schema =
                TableSchema.builder()
                        .column(text("component", false, "Convex component path"))
                        .column(text("table_name", false, "Convex table"))
                        .column(text("document_id", false, "Native document ID"))
                        .column(
                                PhysicalColumn.of(
                                        "change_timestamp_ns",
                                        BasicType.LONG_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "Provider timestamp in nanoseconds"))
                        .column(text("operation", false, "Snapshot, upsert or delete"))
                        .column(text("payload", false, "Complete native record as JSON"))
                        .build();
        table =
                CatalogTable.of(
                        TableIdentifier.of(NAME, "convex", "records"),
                        schema,
                        Map.of(),
                        List.of(),
                        "Convex records");
    }

    private static PhysicalColumn text(String name, boolean nullable, String description) {
        return PhysicalColumn.of(
                name, BasicType.STRING_TYPE, (Long) null, nullable, null, description);
    }

    @Override
    public String getPluginName() {
        return NAME;
    }

    @Override
    public Boundedness getBoundedness() {
        return options.mode == ConvexSourceOptions.Mode.STREAMING
                ? Boundedness.UNBOUNDED
                : Boundedness.BOUNDED;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return List.of(table);
    }

    /**
     * Creates the worker without contacting Convex.
     *
     * <p>Each assigned split determines the specific Convex requests to make.
     */
    @Override
    public SourceReader<SeaTunnelRow, ConvexSplit> createReader(SourceReader.Context context) {
        return new ConvexReader(context, options, table.getTableId().toTablePath().getFullName());
    }

    /**
     * Initializes one reader for the provider-wide selection and cursor.
     *
     * <p>The coordinator assigns ownership but does not fetch provider data.
     */
    @Override
    public SourceSplitEnumerator<ConvexSplit, ConvexEnumerator.Snapshot> createEnumerator(
            SourceSplitEnumerator.Context<ConvexSplit> context) {
        return new ConvexEnumerator(context, options, null);
    }

    /**
     * Restores coordinator ownership before considering another assignment.
     *
     * <p>Once a worker accepts the split, only its checkpoint owns the traversal.
     */
    @Override
    public SourceSplitEnumerator<ConvexSplit, ConvexEnumerator.Snapshot> restoreEnumerator(
            SourceSplitEnumerator.Context<ConvexSplit> context,
            ConvexEnumerator.Snapshot checkpoint) {
        return new ConvexEnumerator(context, options, checkpoint);
    }
}
