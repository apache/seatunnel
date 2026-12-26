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

package org.apache.seatunnel.connectors.seatunnel.paimon.sink;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.options.SinkConnectorCommonOptions;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalogEnum;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkOptions;

import com.google.auto.service.AutoService;

@AutoService(Factory.class)
public class PaimonSinkFactory implements TableSinkFactory {

    @Override
    public String factoryIdentifier() {
        return PaimonSinkOptions.CONNECTOR_IDENTITY;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(
                        PaimonSinkOptions.WAREHOUSE,
                        Conditions.notBlank(PaimonSinkOptions.WAREHOUSE))
                .required(
                        PaimonSinkOptions.DATABASE, Conditions.notBlank(PaimonSinkOptions.DATABASE))
                .required(PaimonSinkOptions.TABLE, Conditions.notBlank(PaimonSinkOptions.TABLE))
                .optional(
                        PaimonSinkOptions.CATALOG_NAME,
                        PaimonSinkOptions.HDFS_SITE_PATH,
                        PaimonSinkOptions.HADOOP_CONF,
                        PaimonSinkOptions.HADOOP_CONF_PATH,
                        PaimonSinkOptions.CATALOG_TYPE,
                        PaimonSinkOptions.TOKEN_PROVIDER,
                        PaimonSinkOptions.TOKEN,
                        PaimonSinkOptions.DLF_ACCESS_KEY_ID,
                        PaimonSinkOptions.DLF_ACCESS_KEY_SECRET,
                        PaimonSinkOptions.DLF_SECURITY_TOKEN,
                        PaimonSinkOptions.DLF_REGION,
                        PaimonSinkOptions.USER,
                        PaimonSinkOptions.PASSWORD,
                        PaimonSinkOptions.SCHEMA_SAVE_MODE,
                        PaimonSinkOptions.DATA_SAVE_MODE,
                        PaimonSinkOptions.NON_PRIMARY_KEY,
                        PaimonSinkOptions.PRIMARY_KEYS,
                        PaimonSinkOptions.PARTITION_KEYS,
                        PaimonSinkOptions.WRITE_PROPS,
                        PaimonSinkOptions.BRANCH,
                        SinkConnectorCommonOptions.MULTI_TABLE_SINK_REPLICA)
                .optional(
                        PaimonSinkOptions.DATABASE_PROPS,
                        Conditions.extension(
                                PaimonSinkOptions.DATABASE_PROPS,
                                PaimonDatabasePropsConditionExtension.INSTANCE))
                .optional(
                        SinkConnectorCommonOptions.TABLE_OPTIONS,
                        Conditions.extension(
                                SinkConnectorCommonOptions.TABLE_OPTIONS,
                                PaimonTableOptionsConditionExtension.INSTANCE))
                .conditional(
                        PaimonSinkOptions.CATALOG_TYPE,
                        PaimonCatalogEnum.HIVE,
                        PaimonSinkOptions.CATALOG_URI)
                .conditional(
                        PaimonSinkOptions.CATALOG_TYPE,
                        PaimonCatalogEnum.REST,
                        PaimonSinkOptions.CATALOG_URI,
                        PaimonSinkOptions.TOKEN_PROVIDER)
                .build();
    }

    @Override
    public TableSink createSink(TableSinkFactoryContext context) {
        ReadonlyConfig readonlyConfig = context.getOptions();
        CatalogTable catalogTable =
                renameCatalogTable(new PaimonSinkConfig(readonlyConfig), context.getCatalogTable());
        return () -> new PaimonSink(context.getOptions(), catalogTable);
    }

    private CatalogTable renameCatalogTable(
            PaimonSinkConfig paimonSinkConfig, CatalogTable catalogTable) {
        TableIdentifier tableId = catalogTable.getTableId();
        String tableName;
        String namespace;
        if (StringUtils.isNotEmpty(paimonSinkConfig.getTable())) {
            tableName = paimonSinkConfig.getTable();
        } else {
            tableName = tableId.getTableName();
        }

        if (StringUtils.isNotEmpty(paimonSinkConfig.getNamespace())) {
            namespace = paimonSinkConfig.getNamespace();
        } else {
            namespace = tableId.getSchemaName();
        }

        TableIdentifier newTableId =
                TableIdentifier.of(
                        tableId.getCatalogName(), namespace, tableId.getSchemaName(), tableName);

        return CatalogTable.of(newTableId, catalogTable);
    }
}
