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
package org.apache.seatunnel.connectors.seatunnel.dingconnect;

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
 * Bounded source for Ding Connect API records.
 *
 * <p>All resource rows share a fixed envelope and retain their complete response object.
 */
public final class DingConnectSource
        implements SeaTunnelSource<SeaTunnelRow, DingConnectSplit, DingConnectEnumerator.Snapshot> {
    private static final long serialVersionUID = 1L;
    static final String NAME = "DingConnect";

    private final DingConnectConfig options;
    private final CatalogTable table;

    DingConnectSource(DingConnectConfig options) {
        this.options = options;
        TableSchema schema =
                TableSchema.builder()
                        .column(text("resource", false, "DingConnect resource"))
                        .column(
                                text(
                                        "record_id",
                                        false,
                                        "Native or derived Ding Connect record identifier"))
                        .column(text("end_utc", true, "Promotion expiration as a UTC instant"))
                        .column(text("payload", false, "Complete native record as JSON"))
                        .build();
        table =
                CatalogTable.of(
                        TableIdentifier.of(NAME, "ding-connect", "records"),
                        schema,
                        Map.of(),
                        List.of(),
                        "DingConnect records");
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
     * Creates the worker without contacting DingConnect.
     *
     * <p>Each assigned split determines the specific DingConnect requests to make.
     */
    @Override
    public SourceReader<SeaTunnelRow, DingConnectSplit> createReader(SourceReader.Context context) {
        return new DingConnectReader(
                context, options, table.getTableId().toTablePath().getFullName());
    }

    /**
     * Initializes the deterministic resource traversal for one reader.
     *
     * <p>The coordinator assigns ownership but does not fetch provider data.
     */
    @Override
    public SourceSplitEnumerator<DingConnectSplit, DingConnectEnumerator.Snapshot> createEnumerator(
            SourceSplitEnumerator.Context<DingConnectSplit> context) {
        return new DingConnectEnumerator(context, options, null);
    }

    /**
     * Restores coordinator ownership before considering another assignment.
     *
     * <p>Once a worker accepts the split, only its checkpoint owns the traversal.
     */
    @Override
    public SourceSplitEnumerator<DingConnectSplit, DingConnectEnumerator.Snapshot>
            restoreEnumerator(
                    SourceSplitEnumerator.Context<DingConnectSplit> context,
                    DingConnectEnumerator.Snapshot checkpoint) {
        return new DingConnectEnumerator(context, options, checkpoint);
    }
}
