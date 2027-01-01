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

package org.apache.seatunnel.connectors.seatunnel.datahub.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitSource;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import java.util.Collections;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.END_SEQUENCE;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.FETCH_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.START_SEQUENCE;

/**
 * Exposes one bounded shard range with a schema that can be resolved before a client is opened.
 *
 * <p>The worker still checks the configured field names and types against the current topic before
 * reading.
 */
public class DataHubSource extends AbstractSingleSplitSource<SeaTunnelRow> {
    private final ReadonlyConfig options;
    private final CatalogTable catalogTable;

    public DataHubSource(ReadonlyConfig options) {
        long start = options.get(START_SEQUENCE);
        long end = options.get(END_SEQUENCE);
        int fetchSize = options.get(FETCH_SIZE);
        if (start < 0 || end <= start) {
            throw new IllegalArgumentException("Require 0 <= start_sequence < end_sequence");
        }
        if (fetchSize < 1 || fetchSize > 1000 || options.get(TIMEOUT) <= 0) {
            throw new IllegalArgumentException(
                    "Require fetch_size in [1, 1000] and positive timeout");
        }
        this.options = options;
        this.catalogTable = CatalogTableUtil.buildWithConfig(options);
    }

    @Override
    public String getPluginName() {
        return "DataHub";
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return Collections.singletonList(catalogTable);
    }

    @Override
    public AbstractSingleSplitReader<SeaTunnelRow> createReader(SingleSplitReaderContext context) {
        return new DataHubSourceReader(context, options, catalogTable);
    }
}
