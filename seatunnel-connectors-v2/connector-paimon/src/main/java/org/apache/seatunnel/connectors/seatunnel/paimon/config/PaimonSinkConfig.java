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

package org.apache.seatunnel.connectors.seatunnel.paimon.config;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.common.SeaTunnelAPIErrorCode;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.SinkConnectorCommonOptions;
import org.apache.seatunnel.api.sink.DataSaveMode;
import org.apache.seatunnel.api.sink.SchemaSaveMode;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

@Getter
@Slf4j
public class PaimonSinkConfig extends PaimonConfig {

    private final SchemaSaveMode schemaSaveMode;
    private final DataSaveMode dataSaveMode;
    private final CoreOptions.ChangelogProducer changelogProducer;
    private final String changelogTmpPath;
    private final String branch;
    private final Boolean nonPrimaryKey;
    private final List<String> primaryKeys;
    private final List<String> partitionKeys;
    /** Runtime writer properties from {@code paimon.table.write-props} only. */
    private final Map<String, String> writeProps;
    /** Database creation properties from {@code paimon.database.props}. */
    private final Map<String, String> databaseProps;
    /**
     * SaveMode auto-create options from {@code table_options}. Applied only when building the
     * Paimon schema for table creation; not merged into runtime {@link #writeProps}.
     */
    private final Map<String, String> tableOptions;

    public PaimonSinkConfig(ReadonlyConfig readonlyConfig) {
        super(readonlyConfig);
        this.schemaSaveMode = readonlyConfig.get(PaimonSinkOptions.SCHEMA_SAVE_MODE);
        this.dataSaveMode = readonlyConfig.get(PaimonSinkOptions.DATA_SAVE_MODE);
        this.nonPrimaryKey = readonlyConfig.get(PaimonSinkOptions.NON_PRIMARY_KEY);
        this.primaryKeys = stringToList(readonlyConfig.get(PaimonSinkOptions.PRIMARY_KEYS), ",");
        if (this.nonPrimaryKey && !this.primaryKeys.isEmpty()) {
            String message =
                    String.format(
                            " `%s` will is empty when `%s`is true, but is %s",
                            PaimonSinkOptions.PRIMARY_KEYS.key(),
                            PaimonSinkOptions.NON_PRIMARY_KEY.key(),
                            this.primaryKeys);
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.NON_PRIMARY_KEY_CHECK_ERROR, message);
        }
        this.partitionKeys =
                stringToList(readonlyConfig.get(PaimonSinkOptions.PARTITION_KEYS), ",");
        this.tableOptions =
                new HashMap<>(
                        readonlyConfig
                                .getOptional(SinkConnectorCommonOptions.TABLE_OPTIONS)
                                .orElse(Collections.emptyMap()));
        // Keep write-props as the runtime writer config only; do not merge table_options here.
        this.writeProps = new HashMap<>(readonlyConfig.get(PaimonSinkOptions.WRITE_PROPS));
        this.databaseProps =
                validateDatabaseProps(readonlyConfig.get(PaimonSinkOptions.DATABASE_PROPS));
        this.changelogProducer =
                Stream.of(CoreOptions.ChangelogProducer.values())
                        .filter(
                                cp ->
                                        cp.toString()
                                                .equalsIgnoreCase(
                                                        writeProps.getOrDefault(
                                                                CoreOptions.CHANGELOG_PRODUCER
                                                                        .key(),
                                                                "")))
                        .findFirst()
                        .orElse(null);
        this.changelogTmpPath =
                writeProps.getOrDefault(
                        PaimonSinkOptions.CHANGELOG_TMP_PATH, System.getProperty("java.io.tmpdir"));
        this.branch = readonlyConfig.get(PaimonSinkOptions.BRANCH);
    }

    /**
     * Overlay runtime dynamic options from {@code paimon.table.write-props} onto a loaded Paimon
     * table, skipping immutable table-creation options via {@link
     * SchemaManager#checkAlterTableOption}.
     */
    public FileStoreTable applyDynamicWriteProps(FileStoreTable table) {
        if (table == null || this.writeProps == null || this.writeProps.isEmpty()) {
            return table;
        }
        Map<String, String> dynamicProps = new HashMap<>();
        List<String> skippedKeys = new ArrayList<>();
        Map<String, String> tableOptions = table.options();
        for (Map.Entry<String, String> entry : this.writeProps.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            if (isNonDynamicOption(key, tableOptions.get(key), value)) {
                skippedKeys.add(key);
                continue;
            }
            dynamicProps.put(key, value);
        }
        if (!skippedKeys.isEmpty()) {
            log.info(
                    "Skipping non-dynamic write-props {} on existing Paimon table '{}'.",
                    skippedKeys,
                    table.name());
        }
        if (dynamicProps.isEmpty()) {
            return table;
        }
        log.info(
                "Applying runtime write-props {} to Paimon table '{}'.",
                dynamicProps.keySet(),
                table.name());
        return (FileStoreTable) table.copy(dynamicProps);
    }

    private static boolean isNonDynamicOption(String key, String existingValue, String newValue) {
        // Keep existing PaimonSinkWriter contract: changelog-producer uses the table's setting,
        // and changelog-tmp-path is a SeaTunnel-local IOManager setting rather than a Paimon key.
        if (CoreOptions.CHANGELOG_PRODUCER.key().equals(key)
                || PaimonSinkOptions.CHANGELOG_TMP_PATH.equals(key)) {
            return true;
        }
        try {
            SchemaManager.checkAlterTableOption(key, existingValue, newValue, true);
            return false;
        } catch (UnsupportedOperationException e) {
            return true;
        }
    }

    /**
     * Merge options for SaveMode schema/table creation. {@code writeProps} wins on key conflict.
     *
     * @param tableOptions sink {@code table_options}
     * @param writeProps sink {@code paimon.table.write-props}
     * @return a new mutable map suitable for {@code Schema.Builder#options}
     */
    public static Map<String, String> mergeSchemaCreationOptions(
            Map<String, String> tableOptions, Map<String, String> writeProps) {
        Map<String, String> merged = new HashMap<>();
        if (tableOptions != null && !tableOptions.isEmpty()) {
            merged.putAll(tableOptions);
        }
        if (writeProps != null && !writeProps.isEmpty()) {
            merged.putAll(writeProps);
        }
        return merged;
    }

    /**
     * Validates {@code paimon.database.props}, rejecting blank keys, keys with leading/trailing
     * whitespace, null values, and blank {@code owner} values while allowing arbitrary catalog
     * database property keys to pass through.
     */
    public static Map<String, String> validateDatabaseProps(Map<String, String> databaseProps) {
        if (databaseProps == null || databaseProps.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> validated = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : databaseProps.entrySet()) {
            String key = entry.getKey();
            if (StringUtils.isBlank(key)) {
                throw new SeaTunnelRuntimeException(
                        SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                        "paimon.database.props contains a blank property key.");
            }
            if (!key.equals(key.trim())) {
                throw new SeaTunnelRuntimeException(
                        SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                        String.format(
                                "paimon.database.props property key '%s' must not have leading or trailing whitespace.",
                                key));
            }
            String value = entry.getValue();
            if (value == null) {
                throw new SeaTunnelRuntimeException(
                        SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                        String.format("paimon.database.props property '%s' has null value.", key));
            }
            if (Catalog.OWNER_PROP.equals(key) && StringUtils.isBlank(value)) {
                throw new SeaTunnelRuntimeException(
                        SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                        String.format(
                                "paimon.database.props property '%s' must not be blank.",
                                Catalog.OWNER_PROP));
            }
            validated.put(key, value);
        }
        return validated;
    }
}
