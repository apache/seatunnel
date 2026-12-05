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

package org.apache.seatunnel.api.table.factory;

import org.apache.seatunnel.api.metalake.TableSchemaDiscoverer;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.connector.TableSource;

import java.io.Serializable;
import java.util.List;

/** Creates a table source during job planning. */
public interface TableSourceFactory extends Factory {

    /**
     * Creates the table source for a configured plugin instance. The planner supplies the options,
     * connector class loader and metadata settings through the context. A factory that only
     * describes a legacy source may inherit the default implementation.
     *
     * @param context the non-null planning context for this source
     * @return the table source used to construct the connector
     * @throws UnsupportedOperationException from the default implementation to select the legacy
     *     source
     */
    default <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        throw new UnsupportedOperationException(FactoryUtil.LEGACY_FACTORY_MESSAGE);
    }

    /** Discovers the catalog tables described by the source configuration and metadata settings. */
    default List<CatalogTable> discoverTableSchemas(TableSourceFactoryContext context) {
        try (TableSchemaDiscoverer metaLakeSchemaDiscoverer =
                new TableSchemaDiscoverer(context, factoryIdentifier())) {
            return metaLakeSchemaDiscoverer.discoverTableSchemas();
        }
    }

    /** Returns the source class used to inspect capabilities such as parallel execution. */
    Class<? extends SeaTunnelSource> getSourceClass();
}
