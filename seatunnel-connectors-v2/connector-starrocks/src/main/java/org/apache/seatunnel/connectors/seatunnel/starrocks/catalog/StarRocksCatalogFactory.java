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

package org.apache.seatunnel.connectors.seatunnel.starrocks.catalog;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.options.SinkConnectorCommonOptions;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.factory.CatalogFactory;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.StarRocksSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.StarRocksSourceOptions;

import com.google.auto.service.AutoService;

@AutoService(Factory.class)
public class StarRocksCatalogFactory implements CatalogFactory {
    public static final String IDENTIFIER = StarRocksSinkOptions.CONNECTOR_IDENTITY;

    /**
     * Only catalog discovery needs this switch. A StarRocks source uses the column types declared
     * in the job schema and never reads this catalog option.
     */
    static final Option<Boolean> HANDLE_JSON_AS_STRING =
            Options.key("handle_json_as_string")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Expose StarRocks JSON columns as STRING by default. Set false for native JSON catalog discovery.");

    @Override
    public Catalog createCatalog(String catalogName, ReadonlyConfig options) {
        return new StarRocksCatalog(
                catalogName,
                options.get(StarRocksSourceOptions.USERNAME),
                options.get(StarRocksSourceOptions.PASSWORD),
                options.get(StarRocksSinkOptions.BASE_URL),
                options.get(StarRocksSinkOptions.SAVE_MODE_CREATE_TEMPLATE),
                options.get(SinkConnectorCommonOptions.TABLE_OPTIONS),
                options.get(HANDLE_JSON_AS_STRING));
    }

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(StarRocksSinkOptions.BASE_URL)
                .required(StarRocksSourceOptions.USERNAME)
                .required(StarRocksSourceOptions.PASSWORD)
                .optional(HANDLE_JSON_AS_STRING)
                .build();
    }
}
