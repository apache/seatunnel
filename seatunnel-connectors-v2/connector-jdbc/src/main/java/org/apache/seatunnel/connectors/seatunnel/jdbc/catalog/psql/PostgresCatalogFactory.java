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

package org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.psql;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.factory.CatalogFactory;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.common.utils.JdbcUrlUtil;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcCommonOptions;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresJdbcOptions;

import com.google.auto.service.AutoService;

@AutoService(Factory.class)
public class PostgresCatalogFactory implements CatalogFactory {

    @Override
    public String factoryIdentifier() {
        return DatabaseIdentifier.POSTGRESQL;
    }

    /**
     * Preserves shared catalog interpretation for direct API and CDC callers. Native vector
     * discovery is authorized only through the separate JDBC dialect hook.
     */
    @Override
    public Catalog createCatalog(String catalogName, ReadonlyConfig options) {
        if (options.get(PostgresJdbcOptions.VECTOR_MAPPING)
                == PostgresJdbcOptions.VectorMapping.NATIVE) {
            throw new IllegalArgumentException(
                    "postgres.vector_mapping=native requires the PostgreSQL Jdbc source/sink; "
                            + "shared catalogs and CDC retain legacy type mapping");
        }
        return createCatalog(catalogName, options, false);
    }

    /**
     * Selects native mapping only for a dialect authorized by the matched PostgreSQL JDBC factory.
     * Shared factory discovery deliberately continues to use the legacy createCatalog overload.
     */
    public static Catalog createNativeJdbcCatalog(String catalogName, ReadonlyConfig options) {
        ConfigValidator.of(options).validate(JdbcCommonOptions.baseCatalogRule().build());
        return createCatalog(catalogName, options, true);
    }

    private static Catalog createCatalog(
            String catalogName, ReadonlyConfig options, boolean nativeVectorMapping) {
        String urlWithDatabase = options.get(JdbcCommonOptions.URL);
        JdbcUrlUtil.UrlInfo urlInfo = JdbcUrlUtil.getUrlInfo(urlWithDatabase);
        return new PostgresCatalog(
                catalogName,
                options.get(JdbcCommonOptions.USERNAME),
                options.get(JdbcCommonOptions.PASSWORD),
                urlInfo,
                options.get(JdbcCommonOptions.SCHEMA),
                options.get(JdbcCommonOptions.DRIVER),
                nativeVectorMapping);
    }

    @Override
    public OptionRule optionRule() {
        return JdbcCommonOptions.baseCatalogRule().build();
    }
}
