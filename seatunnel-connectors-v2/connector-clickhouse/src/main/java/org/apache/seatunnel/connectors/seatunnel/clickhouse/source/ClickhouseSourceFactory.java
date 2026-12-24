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

package org.apache.seatunnel.connectors.seatunnel.clickhouse.source;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.common.SeaTunnelAPIErrorCode;
import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseTableConfig;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.exception.ClickhouseConnectorException;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.sink.file.ClickhouseTable;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.util.ClickhouseProxy;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.util.ClickhouseUtil;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.util.TypeConvertUtil;

import com.clickhouse.client.ClickHouseColumn;
import com.clickhouse.client.ClickHouseDataType;
import com.clickhouse.client.ClickHouseException;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseResponse;
import com.google.auto.service.AutoService;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.sql.SQLException;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseBaseOptions.CLICKHOUSE_CONFIG;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseBaseOptions.HOST;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseBaseOptions.PASSWORD;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseBaseOptions.SERVER_TIME_ZONE;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseBaseOptions.TABLE_PATH;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseBaseOptions.USERNAME;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseSourceOptions.CLICKHOUSE_BATCH_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseSourceOptions.CLICKHOUSE_FILTER_QUERY;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseSourceOptions.CLICKHOUSE_PARTITION_LIST;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseSourceOptions.CLICKHOUSE_SPLIT_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseSourceOptions.READ_TIMESTAMP_TZ;
import static org.apache.seatunnel.connectors.seatunnel.clickhouse.config.ClickhouseSourceOptions.SQL;

@Slf4j
@AutoService(Factory.class)
public class ClickhouseSourceFactory implements TableSourceFactory {
    @Override
    public String factoryIdentifier() {
        return "Clickhouse";
    }

    @Override
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        ClickhouseSourceConfig clickhouseSourceConfig =
                ClickhouseSourceConfig.of(context.getOptions());

        List<ClickhouseTableConfig> tableConfigs = clickhouseSourceConfig.getTableconfigList();

        Map<TablePath, ClickhouseSourceTable> clickhouseSourceTables = new HashMap<>();
        Map<TablePath, List<ClickHouseNode>> nodesMap = new HashMap<>();

        for (ClickhouseTableConfig tableConfig : tableConfigs) {

            String sql = tableConfig.getSql();
            TablePath tablePath = tableConfig.getTableIdentifier();

            List<ClickHouseNode> nodes =
                    ClickhouseUtil.createNodes(
                            clickhouseSourceConfig.getHost(),
                            tablePath.getDatabaseName(),
                            clickhouseSourceConfig.getServerTimeZone(),
                            clickhouseSourceConfig.getUsername(),
                            clickhouseSourceConfig.getPassword(),
                            clickhouseSourceConfig.getClickhouseConfig());

            ClickHouseNode currentServer =
                    nodes.get(ThreadLocalRandom.current().nextInt(nodes.size()));

            try (ClickhouseProxy proxy = new ClickhouseProxy(currentServer);
                    ClickHouseResponse response =
                            proxy.getClickhouseConnection()
                                    .query(
                                            generateQuerySql(
                                                    sql,
                                                    tablePath.getDatabaseName(),
                                                    tablePath.getTableName()))
                                    .executeAndWait()) {

                // Query primary key
                Optional<PrimaryKey> primaryKey = Optional.empty();
                try {
                    primaryKey =
                            proxy.getPrimaryKey(
                                    tablePath.getDatabaseName(), tablePath.getTableName());
                    log.info(
                            "ClickhouseSourceFactory: queried primary key for table {}.{}: {}",
                            tablePath.getDatabaseName(),
                            tablePath.getTableName(),
                            primaryKey.isPresent()
                                    ? primaryKey.get().getColumnNames()
                                    : "NOT FOUND");
                } catch (SQLException e) {
                    log.warn(
                            "Failed to get primary key for table {}.{}, will create table without primary key",
                            tablePath.getDatabaseName(),
                            tablePath.getTableName(),
                            e);
                }

                TableSchema.Builder builder = TableSchema.builder();

                // Add primary key if exists
                primaryKey.ifPresent(
                        pk -> {
                            builder.primaryKey(pk);
                            log.debug(
                                    "ClickhouseSourceFactory: added primary key to TableSchema: {}",
                                    pk.getColumnNames());
                        });

                List<ClickHouseColumn> columns = response.getColumns();
                Map<String, Integer> timestampTzScales =
                        clickhouseSourceConfig.isReadTimestampTz()
                                ? new LinkedHashMap<>()
                                : Collections.emptyMap();

                columns.forEach(
                        column -> {
                            SeaTunnelDataType<?> type;
                            if (clickhouseSourceConfig.isReadTimestampTz()
                                    && !column.isArray()
                                    && column.getDataType() == ClickHouseDataType.DateTime64
                                    && column.getTimeZone() != null) {
                                timestampTzScales.put(column.getColumnName(), column.getScale());
                                type = LocalTimeType.OFFSET_DATE_TIME_TYPE;
                            } else {
                                type = TypeConvertUtil.convert(column);
                            }
                            PhysicalColumn physicalColumn =
                                    PhysicalColumn.of(
                                            column.getColumnName(),
                                            type,
                                            (long) column.getEstimatedLength(),
                                            column.getScale(),
                                            column.isNullable(),
                                            null,
                                            null);
                            builder.column(physicalColumn);
                        });

                String catalogName = "clickhouse_catalog";

                CatalogTable catalogTable =
                        CatalogTable.of(
                                TableIdentifier.of(
                                        catalogName,
                                        tablePath.getDatabaseName(),
                                        tablePath.getTableName()),
                                builder.build(),
                                Collections.emptyMap(),
                                Collections.emptyList(),
                                "",
                                catalogName);

                boolean isComplexSql =
                        StringUtils.isNotEmpty(sql)
                                && (tablePath == TablePath.DEFAULT || proxy.isComplexSql(sql));

                ClickhouseTable clickhouseTable =
                        isComplexSql
                                ? null
                                : proxy.getClickhouseTable(
                                        proxy.getClickhouseConnection(),
                                        tablePath.getDatabaseName(),
                                        tablePath.getTableName());

                ClickhouseSourceTable clickhouseSourceTable =
                        ClickhouseSourceTable.builder()
                                .tablePath(tablePath)
                                .clickhouseTable(clickhouseTable)
                                .originQuery(sql)
                                .filterQuery(tableConfig.getFilterQuery())
                                .splitSize(tableConfig.getSplitSize())
                                .batchSize(tableConfig.getBatchSize())
                                .partitionList(tableConfig.getPartitionList())
                                .isSqlStrategyRead(tableConfig.isSqlStrategyRead())
                                .isComplexSql(isComplexSql)
                                .catalogTable(catalogTable)
                                .timestampTzScales(timestampTzScales)
                                .build();

                clickhouseSourceTables.put(tablePath, clickhouseSourceTable);
                // The database may be different for each tableConfig
                // so create a separate nodes for each tablePath
                nodesMap.put(tablePath, nodes);

            } catch (ClickHouseException e) {
                throw new ClickhouseConnectorException(
                        SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                        String.format(
                                "PluginName: %s, PluginType: %s, Message: %s",
                                factoryIdentifier(), PluginType.SOURCE, e.getMessage()));
            }
        }

        return () ->
                (SeaTunnelSource<T, SplitT, StateT>)
                        new ClickhouseSource(
                                nodesMap, clickhouseSourceTables, clickhouseSourceConfig);
    }

    private String modifySQLToLimit1(String sql) {
        return String.format("SELECT * FROM (%s) s LIMIT 1", sql);
    }

    private String generateQuerySql(String sql, String database, String table) {
        if (StringUtils.isNotEmpty(sql)) {
            return modifySQLToLimit1(sql);
        }

        return String.format("SELECT * FROM %s.%s LIMIT 1", database, table);
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(USERNAME, PASSWORD)
                .required(HOST, Conditions.notBlank(HOST))
                .optional(
                        TABLE_PATH,
                        CLICKHOUSE_CONFIG,
                        SERVER_TIME_ZONE,
                        SQL,
                        CLICKHOUSE_SPLIT_SIZE,
                        CLICKHOUSE_PARTITION_LIST,
                        CLICKHOUSE_BATCH_SIZE,
                        READ_TIMESTAMP_TZ,
                        CLICKHOUSE_FILTER_QUERY)
                .build();
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return ClickhouseSource.class;
    }
}
