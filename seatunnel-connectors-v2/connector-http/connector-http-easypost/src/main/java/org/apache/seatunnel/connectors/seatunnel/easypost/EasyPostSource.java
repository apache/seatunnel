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
package org.apache.seatunnel.connectors.seatunnel.easypost;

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
 * Bounded source for EasyPost API records.
 *
 * <p>Resources share one schema. Administrative resources yield explicit metadata projections.
 */
public final class EasyPostSource
        implements SeaTunnelSource<SeaTunnelRow, EasyPostSplit, EasyPostEnumerator.Snapshot> {
    private static final long serialVersionUID = 1L;
    static final String NAME = "EasyPost";

    private final EasyPostSourceOptions options;
    private final CatalogTable table;

    EasyPostSource(EasyPostSourceOptions options) {
        this.options = options;
        TableSchema schema =
                TableSchema.builder()
                        .column(text("resource", false, "EasyPost record family"))
                        .column(text("record_id", false, "Provider record identity"))
                        .column(text("record_time", true, "Selected provider time in UTC"))
                        .column(text("payload", false, "Native item or safe metadata as JSON"))
                        .build();
        table =
                CatalogTable.of(
                        TableIdentifier.of(NAME, "easypost", "records"),
                        schema,
                        Map.of(),
                        List.of(),
                        "EasyPost API records");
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
     * Creates the worker without contacting EasyPost.
     *
     * <p>The assigned split determines which EasyPost list request comes next.
     */
    @Override
    public SourceReader<SeaTunnelRow, EasyPostSplit> createReader(SourceReader.Context context) {
        return new EasyPostReader(context, options, table.getTableId().toTablePath().getFullName());
    }

    /**
     * Initializes the ordered resource traversal for one reader.
     *
     * <p>The coordinator assigns ownership but does not fetch provider data.
     */
    @Override
    public SourceSplitEnumerator<EasyPostSplit, EasyPostEnumerator.Snapshot> createEnumerator(
            SourceSplitEnumerator.Context<EasyPostSplit> context) {
        return new EasyPostEnumerator(context, options, null);
    }

    /**
     * Restores coordinator ownership before considering another assignment.
     *
     * <p>Once a worker accepts the split, only its checkpoint owns the list position.
     */
    @Override
    public SourceSplitEnumerator<EasyPostSplit, EasyPostEnumerator.Snapshot> restoreEnumerator(
            SourceSplitEnumerator.Context<EasyPostSplit> context,
            EasyPostEnumerator.Snapshot checkpoint) {
        return new EasyPostEnumerator(context, options, checkpoint);
    }
}
