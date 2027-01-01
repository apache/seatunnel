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

package org.apache.seatunnel.connectors.seatunnel.salesforce.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitEnumeratorState;
import org.apache.seatunnel.connectors.seatunnel.salesforce.config.SalesforceCdcConfig;

import java.util.Collections;
import java.util.List;

/**
 * One ordered CDC channel with a fixed envelope schema and one checkpointed reader. Object
 * snapshots and column projection remain exclusive to the batch source.
 */
public final class SalesforceCdcSource
        implements SeaTunnelSource<SeaTunnelRow, SingleSplit, SingleSplitEnumeratorState> {
    // Catalog discovery and emitted rows must identify the same event table.
    static final TableIdentifier EVENTS = TableIdentifier.of("Salesforce", "cdc", "events");
    private final SalesforceCdcConfig config;

    public SalesforceCdcSource(ReadonlyConfig options) {
        config = new SalesforceCdcConfig(options);
    }

    @Override
    public String getPluginName() {
        return "Salesforce";
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.UNBOUNDED;
    }

    /**
     * Keep one stable envelope across object types. A partial event must never be mistaken for a
     * full object row.
     */
    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        String[] names = {
            "channel",
            "replay_id",
            "change_type",
            "entity_name",
            "record_ids",
            "change_header",
            "payload"
        };
        TableSchema.Builder schema = TableSchema.builder();
        for (int index = 0; index < names.length; index++) {
            SeaTunnelDataType<?> type = index == 1 ? BasicType.LONG_TYPE : BasicType.STRING_TYPE;
            schema.column(PhysicalColumn.of(names[index], type, null, null, false, null, null));
        }
        return Collections.singletonList(
                CatalogTable.of(
                        EVENTS,
                        schema.build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        ""));
    }

    /**
     * One subscriber owns the channel order. A second reader would deliver duplicate events with an
     * independent cursor.
     */
    @Override
    public SalesforceCdcReader createReader(SourceReader.Context context) {
        if (context.getIndexOfSubtask() != 0) {
            throw new IllegalArgumentException("Salesforce CDC requires source parallelism 1");
        }
        return new SalesforceCdcReader(config);
    }

    @Override
    public SourceSplitEnumerator<SingleSplit, SingleSplitEnumeratorState> createEnumerator(
            SourceSplitEnumerator.Context<SingleSplit> context) {
        return new SingleSplitEnumerator(context) {
            /**
             * Zeta can return an empty split list for a checkpoint taken before assignment. Leave
             * that reader pending so run can assign the initial split normally.
             */
            @Override
            public void addSplitsBack(List<SingleSplit> splits, int subtaskId) {
                if (splits.isEmpty()) {
                    return;
                }
                if (splits.size() != 1) {
                    throw new IllegalArgumentException(
                            "Expected one Salesforce CDC split on restore");
                }
                super.addSplitsBack(splits, subtaskId);
            }
        };
    }

    /**
     * The cursor belongs to the restored reader split. The enumerator never derives a position from
     * the startup configuration.
     */
    @Override
    public SourceSplitEnumerator<SingleSplit, SingleSplitEnumeratorState> restoreEnumerator(
            SourceSplitEnumerator.Context<SingleSplit> context, SingleSplitEnumeratorState state) {
        return createEnumerator(context);
    }
}
