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
package org.apache.seatunnel.connectors.seatunnel.dremio;

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.List;
import java.util.Map;

/**
 * Bounded source for Dremio API records.
 *
 * <p>All resource rows share a fixed envelope and retain their complete response object.
 */
public final class DremioSource
        implements SeaTunnelSource<SeaTunnelRow, DremioSplit, DremioEnumerator.Snapshot> {
    private static final long serialVersionUID = 1L;
    static final String NAME = "Dremio";

    private final DremioConfig options;
    private final CatalogTable table;

    DremioSource(DremioConfig options) {
        this.options = options;
        TableSchema schema =
                TableSchema.builder()
                        .column(text("id", false, "Native catalog entity ID"))
                        .column(
                                PhysicalColumn.of(
                                        "path",
                                        ArrayType.STRING_ARRAY_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "Native catalog path segments"))
                        .column(text("type", false, "Native entity type"))
                        .column(text("container_type", true, "Native container type when returned"))
                        .column(text("tag", true, "Native entity version tag"))
                        .column(
                                text(
                                        "created_at",
                                        true,
                                        "Provider creation timestamp when returned"))
                        .column(text("project_id", true, "Cloud project UUID when configured"))
                        .column(text("payload", false, "Complete native catalog object as JSON"))
                        .build();
        table =
                CatalogTable.of(
                        TableIdentifier.of(NAME, "dremio", "catalog"),
                        schema,
                        Map.of(),
                        List.of(),
                        "Dremio root catalog");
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
        return Boundedness.BOUNDED;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return List.of(table);
    }

    /**
     * Creates the worker without contacting Dremio.
     *
     * <p>The assigned split determines whether the catalog has already completed.
     */
    @Override
    public SourceReader<SeaTunnelRow, DremioSplit> createReader(SourceReader.Context context) {
        return new DremioReader(context, options, table.getTableId().toTablePath().getFullName());
    }

    /**
     * Initializes the root catalog traversal for one reader.
     *
     * <p>The coordinator assigns ownership but does not fetch provider data.
     */
    @Override
    public SourceSplitEnumerator<DremioSplit, DremioEnumerator.Snapshot> createEnumerator(
            SourceSplitEnumerator.Context<DremioSplit> context) {
        return new DremioEnumerator(context, options, null);
    }

    /**
     * Restores coordinator ownership before considering another assignment.
     *
     * <p>Once a worker accepts the split, only its checkpoint owns the catalog position.
     */
    @Override
    public SourceSplitEnumerator<DremioSplit, DremioEnumerator.Snapshot> restoreEnumerator(
            SourceSplitEnumerator.Context<DremioSplit> context,
            DremioEnumerator.Snapshot checkpoint) {
        return new DremioEnumerator(context, options, checkpoint);
    }
}
