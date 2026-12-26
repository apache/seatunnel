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

package org.apache.seatunnel.connectors.seatunnel.paimon.catalog;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.options.SinkConnectorCommonOptions;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.factory.CatalogFactory;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonDatabasePropsConditionExtension;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonTableOptionsConditionExtension;

import com.google.auto.service.AutoService;

@AutoService(Factory.class)
public class PaimonCatalogFactory implements CatalogFactory {
    @Override
    public Catalog createCatalog(String catalogName, ReadonlyConfig readonlyConfig) {
        return new PaimonCatalog(catalogName, readonlyConfig);
    }

    @Override
    public String factoryIdentifier() {
        return "Paimon";
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(
                        PaimonBaseOptions.WAREHOUSE,
                        Conditions.notBlank(PaimonBaseOptions.WAREHOUSE))
                .required(
                        PaimonBaseOptions.DATABASE, Conditions.notBlank(PaimonBaseOptions.DATABASE))
                .required(PaimonBaseOptions.TABLE, Conditions.notBlank(PaimonBaseOptions.TABLE))
                .optional(
                        PaimonBaseOptions.CATALOG_NAME,
                        PaimonBaseOptions.HDFS_SITE_PATH,
                        PaimonBaseOptions.HADOOP_CONF,
                        PaimonBaseOptions.HADOOP_CONF_PATH,
                        PaimonBaseOptions.CATALOG_TYPE,
                        PaimonBaseOptions.TOKEN_PROVIDER,
                        PaimonBaseOptions.TOKEN,
                        PaimonBaseOptions.DLF_ACCESS_KEY_ID,
                        PaimonBaseOptions.DLF_ACCESS_KEY_SECRET,
                        PaimonBaseOptions.DLF_SECURITY_TOKEN,
                        PaimonBaseOptions.DLF_REGION,
                        PaimonBaseOptions.USER,
                        PaimonBaseOptions.PASSWORD,
                        PaimonSinkOptions.SCHEMA_SAVE_MODE,
                        PaimonSinkOptions.DATA_SAVE_MODE,
                        PaimonSinkOptions.NON_PRIMARY_KEY,
                        PaimonSinkOptions.PRIMARY_KEYS,
                        PaimonSinkOptions.PARTITION_KEYS,
                        PaimonSinkOptions.WRITE_PROPS,
                        PaimonSinkOptions.BRANCH)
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
                        PaimonBaseOptions.CATALOG_TYPE,
                        PaimonCatalogEnum.HIVE,
                        PaimonBaseOptions.CATALOG_URI)
                .conditional(
                        PaimonBaseOptions.CATALOG_TYPE,
                        PaimonCatalogEnum.REST,
                        PaimonBaseOptions.CATALOG_URI,
                        PaimonBaseOptions.TOKEN_PROVIDER)
                .build();
    }
}
