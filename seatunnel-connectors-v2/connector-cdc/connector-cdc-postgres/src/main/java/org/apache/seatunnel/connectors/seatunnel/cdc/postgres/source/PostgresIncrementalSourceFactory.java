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

package org.apache.seatunnel.connectors.seatunnel.cdc.postgres.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConditionExtension;
import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceTableConfig;
import org.apache.seatunnel.connectors.cdc.base.option.JdbcSourceOptions;
import org.apache.seatunnel.connectors.cdc.base.option.SourceOptions;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.source.BaseChangeStreamTableSourceFactory;
import org.apache.seatunnel.connectors.cdc.base.utils.CatalogTableUtils;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.config.PostgresIncrementalSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.config.PostgresSourceConfigFactory;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.utils.PostgresPublishedColumns;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcCommonOptions;

import com.google.auto.service.AutoService;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

import static org.apache.seatunnel.api.configuration.util.Conditions.notBlank;

@AutoService(Factory.class)
@Slf4j
public class PostgresIncrementalSourceFactory extends BaseChangeStreamTableSourceFactory {

    private static final String PGOUTPUT = "pgoutput";

    private static final ConditionExtension<String> SSL_MODE_VALIDATOR =
            new ConditionExtension<String>() {
                @Override
                public String description() {
                    return "must be one of [disable, require, verify-ca, verify-full] (case-insensitive)";
                }

                @Override
                public boolean evaluate(ReadonlyConfig config, String value) {
                    if (value == null) {
                        return false;
                    }
                    String normalized = value.trim().toLowerCase(Locale.ROOT);
                    if (!PostgresSourceConfigFactory.isSupportedSslMode(normalized)) {
                        throw new OptionValidationException(
                                "Invalid sslmode '%s'. Valid values: disable, require, verify-ca, verify-full.",
                                value);
                    }
                    return true;
                }
            };

    private static final ConditionExtension<String> PUBLICATION_AUTOCREATE_MODE_VALIDATOR =
            new ConditionExtension<String>() {
                @Override
                public String description() {
                    return "must be one of [disabled, filtered, all_tables] (case-insensitive)";
                }

                @Override
                public boolean evaluate(ReadonlyConfig config, String value) {
                    if (value == null) {
                        return false;
                    }
                    String normalized = value.trim().toLowerCase(Locale.ROOT);
                    if (!PostgresSourceConfigFactory.isSupportedPublicationAutocreateMode(
                            normalized)) {
                        throw new OptionValidationException(
                                "Invalid publication.autocreate.mode '%s'. Valid values: disabled, filtered, all_tables.",
                                value);
                    }
                    return true;
                }
            };

    @Override
    public String factoryIdentifier() {
        return org.apache.seatunnel.connectors.seatunnel.cdc.postgres.source
                .PostgresIncrementalSource.IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return JdbcSourceOptions.getBaseRule()
                .required(JdbcSourceOptions.USERNAME, JdbcSourceOptions.PASSWORD)
                .required(JdbcCommonOptions.URL, notBlank(JdbcCommonOptions.URL))
                .exclusive(ConnectorCommonOptions.TABLE_NAMES, ConnectorCommonOptions.TABLE_PATTERN)
                .optional(
                        JdbcSourceOptions.DATABASE_NAMES,
                        JdbcSourceOptions.SERVER_TIME_ZONE,
                        JdbcSourceOptions.CONNECT_TIMEOUT_MS,
                        JdbcSourceOptions.CONNECT_MAX_RETRIES,
                        JdbcSourceOptions.CONNECTION_POOL_SIZE,
                        PostgresIncrementalSourceOptions.DECODING_PLUGIN_NAME,
                        PostgresIncrementalSourceOptions.SLOT_NAME,
                        PostgresIncrementalSourceOptions.REQUIRE_REPLICA_IDENTITY_FULL,
                        JdbcSourceOptions.CHUNK_KEY_EVEN_DISTRIBUTION_FACTOR_LOWER_BOUND,
                        JdbcSourceOptions.CHUNK_KEY_EVEN_DISTRIBUTION_FACTOR_UPPER_BOUND,
                        JdbcSourceOptions.SAMPLE_SHARDING_THRESHOLD,
                        JdbcSourceOptions.INVERSE_SAMPLING_RATE,
                        JdbcSourceOptions.SPLIT_ALLOW_SAMPLING,
                        JdbcSourceOptions.TABLE_NAMES_CONFIG,
                        SourceOptions.SCHEMA_CHANGES_ENABLED,
                        SourceOptions.SCHEMA_CHANGES_INCLUDE,
                        SourceOptions.SCHEMA_CHANGES_EXCLUDE)
                .optional(
                        PostgresIncrementalSourceOptions.SSL_MODE,
                        Conditions.extension(
                                PostgresIncrementalSourceOptions.SSL_MODE, SSL_MODE_VALIDATOR))
                .optional(
                        PostgresIncrementalSourceOptions.PUBLICATION_NAME,
                        notBlank(PostgresIncrementalSourceOptions.PUBLICATION_NAME))
                .optional(
                        PostgresIncrementalSourceOptions.PUBLICATION_AUTOCREATE_MODE,
                        Conditions.extension(
                                PostgresIncrementalSourceOptions.PUBLICATION_AUTOCREATE_MODE,
                                PUBLICATION_AUTOCREATE_MODE_VALIDATOR))
                .optional(PostgresSourceOptions.STARTUP_MODE, PostgresSourceOptions.STOP_MODE)
                .conditional(
                        PostgresSourceOptions.STARTUP_MODE,
                        StartupMode.INITIAL,
                        JdbcSourceOptions.EXACTLY_ONCE)
                .conditional(
                        PostgresSourceOptions.STARTUP_MODE,
                        StartupMode.SNAPSHOT_ONLY,
                        JdbcSourceOptions.EXACTLY_ONCE)
                .build();
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return org.apache.seatunnel.connectors.seatunnel.cdc.postgres.source
                .PostgresIncrementalSource.class;
    }

    @Override
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> restoreSource(
                    TableSourceFactoryContext context, List<CatalogTable> restoreTables) {
        return () -> {
            // Load the JDBC driver in to DriverManager
            try {
                Class.forName("org.postgresql.Driver");
            } catch (Exception e) {
                log.warn("Failed to load JDBC driver {}", "org.postgresql.Driver", e);
            }
            ReadonlyConfig config = context.getOptions();
            List<CatalogTable> catalogTables =
                    CatalogTableUtil.getCatalogTables(config, context.getClassLoader());
            if (!restoreTables.isEmpty() && config.get(SourceOptions.SCHEMA_CHANGES_ENABLED)) {
                catalogTables = mergeTableStruct(catalogTables, restoreTables);
            }
            Optional<List<JdbcSourceTableConfig>> tableConfigs =
                    context.getOptions().getOptional(JdbcSourceOptions.TABLE_NAMES_CONFIG);
            if (tableConfigs.isPresent()) {
                catalogTables =
                        CatalogTableUtils.mergeCatalogTableConfig(
                                catalogTables, tableConfigs.get(), s -> TablePath.of(s, true));
            }
            // Debezium passthrough properties override the connector's decoding plugin option.
            String decodingPlugin =
                    config.getOptional(SourceOptions.DEBEZIUM_PROPERTIES)
                            .orElse(Collections.emptyMap())
                            .getOrDefault(
                                    "plugin.name",
                                    config.get(
                                            PostgresIncrementalSourceOptions.DECODING_PLUGIN_NAME));
            // pgoutput streams only published columns; snapshot-only jobs never stream
            if (PGOUTPUT.equalsIgnoreCase(decodingPlugin.trim())
                    && config.get(PostgresSourceOptions.STARTUP_MODE)
                            != StartupMode.SNAPSHOT_ONLY) {
                catalogTables =
                        PostgresPublishedColumns.retainPublishedColumns(config, catalogTables);
            }
            return (SeaTunnelSource<T, SplitT, StateT>)
                    new org.apache.seatunnel.connectors.seatunnel.cdc.postgres.source
                            .PostgresIncrementalSource<>(config, catalogTables);
        };
    }
}
