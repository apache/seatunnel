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

package org.apache.seatunnel.connectors.seatunnel.iceberg.source;

import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.SupportColumnProjection;
import org.apache.seatunnel.api.source.SupportParallelism;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.iceberg.IcebergCatalogLoader;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.iceberg.exception.IcebergConnectorException;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.enumerator.IcebergBatchSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.enumerator.IcebergSplitEnumeratorState;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.enumerator.IcebergStreamSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.reader.IcebergSourceReader;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.split.IcebergFileScanTaskSplit;
import org.apache.seatunnel.connectors.seatunnel.iceberg.utils.ExpressionUtils;
import org.apache.seatunnel.connectors.seatunnel.iceberg.utils.SchemaUtils;

import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;

import lombok.SneakyThrows;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class IcebergSource
        implements SeaTunnelSource<
                        SeaTunnelRow, IcebergFileScanTaskSplit, IcebergSplitEnumeratorState>,
                SupportParallelism,
                SupportColumnProjection {

    private static final long serialVersionUID = 4343414808223919870L;

    private final IcebergSourceConfig sourceConfig;
    private final Map<TablePath, CatalogTable> catalogTables;
    private final Map<TablePath, Pair<Schema, Schema>> tableSchemaProjections;
    private JobContext jobContext;

    public IcebergSource(IcebergSourceConfig config, List<CatalogTable> catalogTables) {
        this.sourceConfig = config;
        this.catalogTables =
                catalogTables.stream()
                        .collect(Collectors.toMap(CatalogTable::getTablePath, table -> table));
        this.tableSchemaProjections = loadIcebergSchemaProjections(config, this.catalogTables);
    }

    private static IcebergConnectorException lineageRequiresInferredSchema(TablePath tablePath) {
        return new IcebergConnectorException(
                CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                "Select Iceberg row lineage columns with query and an inferred schema for table "
                        + tablePath.getFullName());
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return new ArrayList<>(catalogTables.values());
    }

    @Override
    public String getPluginName() {
        return "Iceberg";
    }

    @SneakyThrows
    private Map<TablePath, Pair<Schema, Schema>> loadIcebergSchemaProjections(
            IcebergSourceConfig config, Map<TablePath, CatalogTable> tables) {
        IcebergCatalogLoader catalogFactory = new IcebergCatalogLoader(config);
        Catalog catalog = catalogFactory.loadCatalog();

        Map<TablePath, Pair<Schema, Schema>> icebergTables = new HashMap<>();
        try {
            for (TablePath tablePath : tables.keySet()) {
                CatalogTable catalogTable = tables.get(tablePath);
                Table icebergTable =
                        catalog.loadTable(
                                TableIdentifier.of(
                                        tablePath.getDatabaseName(), tablePath.getTableName()));
                Schema icebergSchema = icebergTable.schema();
                String[] selectedColumns = catalogTable.getTableSchema().getFieldNames();
                if (config.isExplicitSchema()
                        && SchemaUtils.requestsRowLineage(
                                icebergSchema,
                                ExpressionUtils.parseSelectColumns(
                                        config.getTableConfig(tablePath).getQuery()))) {
                    throw lineageRequiresInferredSchema(tablePath);
                }
                Schema projectedSchema =
                        SchemaUtils.includeRequestedRowLineage(
                                        icebergTable, Arrays.asList(selectedColumns))
                                .select(selectedColumns);
                if (config.isExplicitSchema() && SchemaUtils.projectsRowLineage(projectedSchema)) {
                    throw lineageRequiresInferredSchema(tablePath);
                }
                icebergTables.put(tablePath, Pair.of(icebergSchema, projectedSchema));
            }
        } finally {
            if (catalog instanceof AutoCloseable) {
                ((AutoCloseable) catalog).close();
            }
        }
        return icebergTables;
    }

    @Override
    public Boundedness getBoundedness() {
        return JobMode.BATCH.equals(jobContext.getJobMode())
                ? Boundedness.BOUNDED
                : Boundedness.UNBOUNDED;
    }

    @Override
    public void setJobContext(JobContext jobContext) {
        if (JobMode.STREAMING.equals(jobContext.getJobMode())) {
            tableSchemaProjections.forEach(
                    (tablePath, schemas) -> {
                        if (SchemaUtils.projectsRowLineage(schemas.getRight())) {
                            throw new IcebergConnectorException(
                                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                                    "Iceberg row lineage projection requires a batch job for table "
                                            + tablePath.getFullName());
                        }
                    });
        }
        this.jobContext = jobContext;
    }

    @Override
    public SourceReader<SeaTunnelRow, IcebergFileScanTaskSplit> createReader(
            SourceReader.Context readerContext) {
        return new IcebergSourceReader(
                readerContext, sourceConfig, catalogTables, tableSchemaProjections);
    }

    @Override
    public SourceSplitEnumerator<IcebergFileScanTaskSplit, IcebergSplitEnumeratorState>
            createEnumerator(
                    SourceSplitEnumerator.Context<IcebergFileScanTaskSplit> enumeratorContext) {
        if (Boundedness.BOUNDED.equals(getBoundedness())) {
            return new IcebergBatchSplitEnumerator(
                    enumeratorContext, sourceConfig, catalogTables, tableSchemaProjections);
        }
        return new IcebergStreamSplitEnumerator(
                enumeratorContext, sourceConfig, catalogTables, tableSchemaProjections);
    }

    @Override
    public SourceSplitEnumerator<IcebergFileScanTaskSplit, IcebergSplitEnumeratorState>
            restoreEnumerator(
                    SourceSplitEnumerator.Context<IcebergFileScanTaskSplit> enumeratorContext,
                    IcebergSplitEnumeratorState checkpointState) {
        if (Boundedness.BOUNDED.equals(getBoundedness())) {
            return new IcebergBatchSplitEnumerator(
                    enumeratorContext,
                    sourceConfig,
                    catalogTables,
                    tableSchemaProjections,
                    checkpointState);
        }
        return new IcebergStreamSplitEnumerator(
                enumeratorContext,
                sourceConfig,
                catalogTables,
                tableSchemaProjections,
                checkpointState);
    }
}
