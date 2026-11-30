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

package org.apache.seatunnel.connectors.seatunnel.jdbc.sink;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConditionExtension;
import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.options.SinkConnectorCommonOptions;
import org.apache.seatunnel.api.sink.DataSaveMode;
import org.apache.seatunnel.api.sink.SchemaSaveMode;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.SupportSinkDryRunValidation;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialectLoader;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.dialectenum.FieldIdeEnum;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.duckdb.DuckLakeBulkStatementExecutor;
import org.apache.seatunnel.connectors.seatunnel.jdbc.utils.JdbcCatalogUtils;

import org.apache.commons.collections4.CollectionUtils;

import com.google.auto.service.AutoService;

import java.sql.Connection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

@AutoService(Factory.class)
public class JdbcSinkFactory implements TableSinkFactory, SupportSinkDryRunValidation {
    @Override
    public String factoryIdentifier() {
        return "Jdbc";
    }

    private ReadonlyConfig getCatalogOptions(TableSinkFactoryContext context) {
        ReadonlyConfig config = context.getOptions();
        // TODO Remove obsolete code
        Optional<Map<String, String>> catalogOptions =
                config.getOptional(ConnectorCommonOptions.CATALOG_OPTIONS);
        if (catalogOptions.isPresent()) {
            return ReadonlyConfig.fromMap(new HashMap<>(catalogOptions.get()));
        }
        return config;
    }

    @Override
    public void validateInputTableCount(ReadonlyConfig options, int inputTableCount) {
        if (inputTableCount > 1 && options.get(JdbcSinkOptions.DUCKLAKE_BULK_WRITE)) {
            throw new IllegalArgumentException(
                    "ducklake_bulk_write requires a single input table. Multi-table and union inputs are not supported.");
        }
    }

    @Override
    public TableSink createSink(TableSinkFactoryContext context) {
        ReadonlyConfig config = context.getOptions();
        validateDuckLakeIgnoreInheritedKeys(config);
        Map<String, String> sinkTableOptions = config.get(SinkConnectorCommonOptions.TABLE_OPTIONS);
        CatalogTable catalogTable = context.getCatalogTable();
        ReadonlyConfig catalogOptions = getCatalogOptions(context);
        // source table info
        TableIdentifier tableId = catalogTable.getTableId();
        // sink table info
        TablePath sinkTablePath = resolveSinkTablePath(config, catalogOptions, catalogTable);
        // rebuild identifier
        TableIdentifier newTableId =
                TableIdentifier.of(
                        tableId.getCatalogName(),
                        sinkTablePath.getDatabaseName(),
                        sinkTablePath.getSchemaName(),
                        sinkTablePath.getTableName());
        catalogTable =
                CatalogTable.of(
                        newTableId,
                        catalogTable.getTableSchema(),
                        catalogTable.getOptions(),
                        catalogTable.getPartitionKeys(),
                        catalogTable.getComment(),
                        catalogTable.getCatalogName());

        if (config.get(JdbcSinkOptions.DUCKLAKE_BULK_WRITE_IGNORE_INHERITED_KEYS)
                && CollectionUtils.isEmpty(config.get(JdbcSinkOptions.PRIMARY_KEYS))) {
            // Remove keys only from the Sink copy; source metadata remains available to other
            // sinks.
            TableSchema sourceSchema = catalogTable.getTableSchema();
            catalogTable =
                    CatalogTable.of(
                            catalogTable.getTableId(),
                            TableSchema.builder()
                                    .columns(sourceSchema.getColumns())
                                    .constraintKey(
                                            sourceSchema.getConstraintKeys().stream()
                                                    .filter(
                                                            key ->
                                                                    key.getConstraintType()
                                                                            != ConstraintKey
                                                                                    .ConstraintType
                                                                                    .UNIQUE_KEY)
                                                    .collect(Collectors.toList()))
                                    .build(),
                            new HashMap<>(catalogTable.getOptions()),
                            catalogTable.getPartitionKeys(),
                            catalogTable.getComment(),
                            catalogTable.getCatalogName());
        }

        Map<String, String> map = config.toMap();
        if (catalogTable.getTableId().getSchemaName() != null) {
            map.put(
                    JdbcSinkOptions.TABLE.key(),
                    catalogTable.getTableId().getSchemaName()
                            + "."
                            + catalogTable.getTableId().getTableName());
        } else {
            map.put(JdbcSinkOptions.TABLE.key(), catalogTable.getTableId().getTableName());
        }
        map.put(JdbcSinkOptions.DATABASE.key(), catalogTable.getTableId().getDatabaseName());
        PrimaryKey primaryKey = catalogTable.getTableSchema().getPrimaryKey();
        if (CollectionUtils.isEmpty(config.get(JdbcSinkOptions.PRIMARY_KEYS))) {
            if (primaryKey != null && !CollectionUtils.isEmpty(primaryKey.getColumnNames())) {
                map.put(
                        JdbcSinkOptions.PRIMARY_KEYS.key(),
                        String.join(",", primaryKey.getColumnNames()));
            } else {
                Optional<ConstraintKey> keyOptional =
                        catalogTable.getTableSchema().getConstraintKeys().stream()
                                .filter(
                                        key ->
                                                ConstraintKey.ConstraintType.UNIQUE_KEY.equals(
                                                        key.getConstraintType()))
                                .findFirst();
                keyOptional.ifPresent(
                        constraintKey ->
                                map.put(
                                        JdbcSinkOptions.PRIMARY_KEYS.key(),
                                        constraintKey.getColumnNames().stream()
                                                .map(
                                                        ConstraintKey.ConstraintKeyColumn
                                                                ::getColumnName)
                                                .collect(Collectors.joining(","))));
            }
        } else {
            PrimaryKey configPk =
                    PrimaryKey.of(
                            catalogTable.getTablePath().getTableName() + "_config_pk",
                            config.get(JdbcSinkOptions.PRIMARY_KEYS));
            TableSchema tableSchema = catalogTable.getTableSchema();
            catalogTable =
                    CatalogTable.of(
                            catalogTable.getTableId(),
                            TableSchema.builder()
                                    .primaryKey(configPk)
                                    .constraintKey(tableSchema.getConstraintKeys())
                                    .columns(tableSchema.getColumns())
                                    .build(),
                            catalogTable.getOptions(),
                            catalogTable.getPartitionKeys(),
                            catalogTable.getComment(),
                            catalogTable.getCatalogName());
        }
        config = ReadonlyConfig.fromMap(new HashMap<>(map));
        final ReadonlyConfig options = config;
        JdbcSinkConfig sinkConfig = JdbcSinkConfig.of(config);
        if (sinkConfig.isDucklakeBulkWrite()
                && sinkConfig.getPrimaryKeys() != null
                && !sinkConfig.getPrimaryKeys().isEmpty()) {
            throw new OptionValidationException(
                    "ducklake_bulk_write does not support primary_keys. To ignore only inherited"
                            + " source keys, set ducklake_bulk_write_ignore_inherited_keys=true.");
        }
        FieldIdeEnum fieldIdeEnum = config.get(JdbcSinkOptions.FIELD_IDE);
        catalogTable.getOptions().putAll(sinkTableOptions);
        catalogTable
                .getOptions()
                .put("fieldIde", fieldIdeEnum == null ? null : fieldIdeEnum.getValue());
        JdbcDialect dialect =
                JdbcDialectLoader.load(
                        sinkConfig.getJdbcConnectionConfig().getUrl(),
                        sinkConfig.getJdbcConnectionConfig().getCompatibleMode(),
                        sinkConfig.getJdbcConnectionConfig().getDialect(),
                        fieldIdeEnum == null ? null : fieldIdeEnum.getValue());
        dialect.connectionUrlParse(
                sinkConfig.getJdbcConnectionConfig().getUrl(),
                sinkConfig.getJdbcConnectionConfig().getProperties(),
                dialect.defaultParameter());
        CatalogTable finalCatalogTable = catalogTable;
        DataSaveMode dataSaveMode = config.get(JdbcSinkOptions.DATA_SAVE_MODE);
        SchemaSaveMode schemaSaveMode = config.get(JdbcSinkOptions.SCHEMA_SAVE_MODE);
        dialect.validateSaveModes(dataSaveMode, schemaSaveMode);
        return () ->
                new JdbcSink(
                        options,
                        sinkConfig,
                        dialect,
                        schemaSaveMode,
                        dataSaveMode,
                        finalCatalogTable);
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(
                        JdbcSinkOptions.URL,
                        JdbcSinkOptions.DRIVER,
                        JdbcSinkOptions.SCHEMA_SAVE_MODE,
                        JdbcSinkOptions.DATA_SAVE_MODE)
                .optional(
                        JdbcSinkOptions.ORACLE_INSERT_MODE,
                        Conditions.extension(
                                JdbcSinkOptions.ORACLE_INSERT_MODE,
                                new OracleAppendValuesValidator()))
                .optional(
                        JdbcSinkOptions.IS_EXACTLY_ONCE,
                        Conditions.extension(
                                JdbcSinkOptions.IS_EXACTLY_ONCE,
                                new ExactlyOnceMaxRetriesValidator()))
                .optional(
                        JdbcSinkOptions.DUCKLAKE_BULK_WRITE,
                        Conditions.extension(
                                JdbcSinkOptions.DUCKLAKE_BULK_WRITE,
                                new DuckLakeBulkWriteValidator()))
                .optional(
                        JdbcSinkOptions.CREATE_INDEX,
                        JdbcSinkOptions.TABLE,
                        JdbcSinkOptions.SCHEMA,
                        JdbcSinkOptions.USERNAME,
                        JdbcSinkOptions.PASSWORD,
                        JdbcSinkOptions.PROPERTIES,
                        JdbcSinkOptions.CONNECTION_CHECK_TIMEOUT_SEC,
                        JdbcSinkOptions.CONNECT_TIMEOUT_MS,
                        JdbcSinkOptions.SOCKET_TIMEOUT_MS,
                        JdbcSinkOptions.DECIMAL_TYPE_NARROWING,
                        JdbcSinkOptions.INT_TYPE_NARROWING,
                        JdbcSinkOptions.HANDLE_BLOB_AS_STRING,
                        JdbcSinkOptions.USE_KERBEROS,
                        JdbcSinkOptions.KERBEROS_PRINCIPAL,
                        JdbcSinkOptions.KERBEROS_KEYTAB_PATH,
                        JdbcSinkOptions.KRB5_PATH,
                        JdbcSinkOptions.ACCESS_KEY_ID,
                        JdbcSinkOptions.SECRET_ACCESS_KEY,
                        JdbcSinkOptions.REGION,
                        JdbcSinkOptions.BATCH_SIZE,
                        JdbcSinkOptions.BATCH_INTERVAL_MS,
                        JdbcSinkOptions.GENERATE_SINK_SQL,
                        JdbcSinkOptions.AUTO_COMMIT,
                        JdbcSinkOptions.PRIMARY_KEYS,
                        JdbcSinkOptions.DUCKLAKE_BULK_WRITE_IGNORE_INHERITED_KEYS,
                        JdbcSinkOptions.IS_PRIMARY_KEY_UPDATED,
                        JdbcSinkOptions.SUPPORT_UPSERT_BY_INSERT_ONLY,
                        JdbcSinkOptions.UPSERT_BATCH_KEY_ORDERED,
                        JdbcSinkOptions.USE_COPY_STATEMENT,
                        JdbcSinkOptions.COMPATIBLE_MODE,
                        JdbcSinkOptions.ENABLE_UPSERT,
                        JdbcSinkOptions.FIELD_IDE,
                        JdbcSinkOptions.TABLE_PREFIX,
                        JdbcSinkOptions.TABLE_SUFFIX,
                        SinkConnectorCommonOptions.MULTI_TABLE_SINK_REPLICA,
                        JdbcSinkOptions.DIALECT)
                .optional(
                        SinkConnectorCommonOptions.TABLE_OPTIONS,
                        Conditions.extension(
                                SinkConnectorCommonOptions.TABLE_OPTIONS,
                                JdbcTableOptionsConditionExtension.INSTANCE))
                .conditional(
                        JdbcSinkOptions.IS_EXACTLY_ONCE,
                        true,
                        JdbcSinkOptions.XA_DATA_SOURCE_CLASS_NAME,
                        JdbcSinkOptions.MAX_COMMIT_ATTEMPTS,
                        JdbcSinkOptions.TRANSACTION_TIMEOUT_SEC)
                .conditional(JdbcSinkOptions.IS_EXACTLY_ONCE, false, JdbcSinkOptions.MAX_RETRIES)
                .conditional(JdbcSinkOptions.GENERATE_SINK_SQL, true, JdbcSinkOptions.DATABASE)
                .conditional(JdbcSinkOptions.GENERATE_SINK_SQL, false, JdbcSinkOptions.QUERY)
                .conditional(
                        JdbcSinkOptions.DATA_SAVE_MODE,
                        DataSaveMode.CUSTOM_PROCESSING,
                        JdbcSinkOptions.CUSTOM_SQL)
                .build();
    }

    /**
     * Validates sink connectivity and schema compatibility for {@code --dry-run connect} without
     * creating writers, committers, or save-mode handlers, and without executing any DDL/DML.
     *
     * <p>Checks performed:
     *
     * <ul>
     *   <li>Connectivity and credentials, by opening the same catalog (or raw connection) used at
     *       runtime
     *   <li>Target table existence; a missing table only fails when {@code schema_save_mode} is
     *       {@link SchemaSaveMode#ERROR_WHEN_SCHEMA_NOT_EXIST}, because other save modes create it
     *       at runtime
     *   <li>Field compatibility: every upstream field must exist in the target table when it
     *       already exists
     * </ul>
     */
    @Override
    public void validateConnectionForDryRun(TableSinkFactoryContext context) throws Exception {
        ReadonlyConfig config = context.getOptions();
        JdbcSinkConfig sinkConfig = JdbcSinkConfig.of(config);
        FieldIdeEnum fieldIdeEnum = config.get(JdbcSinkOptions.FIELD_IDE);
        JdbcDialect dialect =
                JdbcDialectLoader.load(
                        sinkConfig.getJdbcConnectionConfig().getUrl(),
                        sinkConfig.getJdbcConnectionConfig().getCompatibleMode(),
                        sinkConfig.getJdbcConnectionConfig().getDialect(),
                        fieldIdeEnum == null ? null : fieldIdeEnum.getValue());
        dialect.connectionUrlParse(
                sinkConfig.getJdbcConnectionConfig().getUrl(),
                sinkConfig.getJdbcConnectionConfig().getProperties(),
                dialect.defaultParameter());

        if (sinkConfig.isDucklakeBulkWrite()) {
            TablePath path =
                    resolveSinkTablePath(
                            config, getCatalogOptions(context), context.getCatalogTable());
            String table =
                    path.getSchemaName() == null
                            ? path.getTableName()
                            : path.getSchemaName() + "." + path.getTableName();
            try (Connection connection =
                    dialect.getJdbcConnectionProvider(sinkConfig.getJdbcConnectionConfig())
                            .getOrEstablishConnection()) {
                new DuckLakeBulkStatementExecutor(
                                path.getDatabaseName(),
                                table,
                                context.getCatalogTable().getTableSchema(),
                                dialect.getRowConverter())
                        .validateTarget(connection);
            }
            return;
        }

        Optional<Catalog> optionalCatalog =
                JdbcCatalogUtils.findCatalog(sinkConfig.getJdbcConnectionConfig(), dialect);
        if (!optionalCatalog.isPresent()) {
            // No catalog implementation for this dialect: validate connectivity and credentials
            // with a plain connection, table-level checks are not possible.
            try (Connection connection =
                    dialect.getJdbcConnectionProvider(sinkConfig.getJdbcConnectionConfig())
                            .getOrEstablishConnection()) {
                return;
            }
        }

        try (Catalog catalog = optionalCatalog.get()) {
            catalog.open();

            TablePath targetTablePath = resolveDryRunTargetTablePath(context);
            if (targetTablePath == null) {
                // Custom-query sink or unresolvable table name: connectivity is all we can check.
                return;
            }

            if (!catalog.tableExists(targetTablePath)) {
                if (config.get(JdbcSinkOptions.SCHEMA_SAVE_MODE)
                        == SchemaSaveMode.ERROR_WHEN_SCHEMA_NOT_EXIST) {
                    throw new JdbcConnectorException(
                            JdbcConnectorErrorCode.CONNECT_DATABASE_FAILED,
                            String.format(
                                    "Sink table %s does not exist and schema_save_mode is %s.",
                                    targetTablePath.getFullName(),
                                    SchemaSaveMode.ERROR_WHEN_SCHEMA_NOT_EXIST));
                }
                // Table will be created by save mode at runtime; nothing more to validate.
                return;
            }

            CatalogTable targetTable = catalog.getTable(targetTablePath);
            Set<String> targetColumns =
                    targetTable.getTableSchema().getColumns().stream()
                            .map(column -> column.getName().toLowerCase(Locale.ROOT))
                            .collect(Collectors.toSet());
            List<String> missingColumns =
                    context.getCatalogTable().getTableSchema().getColumns().stream()
                            .map(Column::getName)
                            .filter(name -> !targetColumns.contains(name.toLowerCase(Locale.ROOT)))
                            .collect(Collectors.toList());
            if (!missingColumns.isEmpty()) {
                throw new JdbcConnectorException(
                        JdbcConnectorErrorCode.CONNECT_DATABASE_FAILED,
                        String.format(
                                "Sink table %s is missing upstream fields %s.",
                                targetTablePath.getFullName(), missingColumns));
            }
        }
    }

    /**
     * Resolves the sink table naming shared by {@link #createSink} and dry-run validation:
     * database/table overrides, dotted table name split, schema option, and prefix/suffix. Keeping
     * a single implementation guarantees dry-run validates exactly the table the runtime writes to.
     */
    private TablePath resolveSinkTablePath(
            ReadonlyConfig config, ReadonlyConfig catalogOptions, CatalogTable upstreamTable) {
        String databaseName =
                config.getOptional(JdbcSinkOptions.DATABASE)
                        .orElse(upstreamTable.getTablePath().getDatabaseName());
        String tableNameBefore =
                config.getOptional(JdbcSinkOptions.TABLE)
                        .orElse(upstreamTable.getTablePath().getTableName());
        String[] tableSplitArray = tableNameBefore.split("\\.");
        String tableName = tableSplitArray[tableSplitArray.length - 1];
        String schemaName =
                tableSplitArray.length > 1 ? tableSplitArray[tableSplitArray.length - 2] : null;
        if (StringUtils.isNotBlank(catalogOptions.get(JdbcSinkOptions.SCHEMA))) {
            schemaName = catalogOptions.get(JdbcSinkOptions.SCHEMA);
        }
        String prefix = catalogOptions.get(JdbcSinkOptions.TABLE_PREFIX);
        String suffix = catalogOptions.get(JdbcSinkOptions.TABLE_SUFFIX);
        if (StringUtils.isNotEmpty(prefix)) {
            tableName = prefix + tableName;
        }
        if (StringUtils.isNotEmpty(suffix)) {
            tableName = tableName + suffix;
        }
        return TablePath.of(databaseName, schemaName, tableName);
    }

    /**
     * Resolves the target table path for dry-run validation. Returns {@code null} when the sink
     * writes through a custom query or the table name cannot be determined.
     */
    private TablePath resolveDryRunTargetTablePath(TableSinkFactoryContext context) {
        ReadonlyConfig config = context.getOptions();
        if (config.getOptional(JdbcSinkOptions.QUERY).isPresent()) {
            return null;
        }
        TablePath tablePath =
                resolveSinkTablePath(config, getCatalogOptions(context), context.getCatalogTable());
        if (StringUtils.isBlank(tablePath.getDatabaseName())
                || StringUtils.isBlank(tablePath.getTableName())) {
            return null;
        }
        return tablePath;
    }

    /**
     * Submission-time validator for {@code oracle_insert_mode=APPEND_VALUES}.
     *
     * <p>Enforces config-level incompatibilities that can be detected from the user-supplied
     * options alone: copy statement, exactly-once, auto_commit=false, custom query, and insert-only
     * upsert.
     *
     * <p><b>Note:</b> The {@code primary_keys} conflict is <em>not</em> checked here because
     * primary keys may be derived from the upstream {@code CatalogTable} at factory time (inside
     * {@link #createSink}), which happens after OptionRule validation. That case is guarded at
     * runtime by {@code JdbcOutputFormatBuilder.validateOracleInsertMode}.
     */
    static class OracleAppendValuesValidator
            implements ConditionExtension<JdbcSinkConfig.OracleInsertMode> {
        @Override
        public String description() {
            return "oracle_insert_mode=APPEND_VALUES conflicts with certain options";
        }

        @Override
        public boolean evaluate(ReadonlyConfig config, JdbcSinkConfig.OracleInsertMode value)
                throws OptionValidationException {
            if (value != JdbcSinkConfig.OracleInsertMode.APPEND_VALUES) {
                return true;
            }
            if (config.get(JdbcSinkOptions.USE_COPY_STATEMENT)) {
                throw new OptionValidationException(
                        "oracle_insert_mode=APPEND_VALUES does not support copy statement.");
            }
            if (config.get(JdbcSinkOptions.IS_EXACTLY_ONCE)) {
                throw new OptionValidationException(
                        "oracle_insert_mode=APPEND_VALUES does not support exactly-once.");
            }
            if (!config.get(JdbcSinkOptions.AUTO_COMMIT)) {
                throw new OptionValidationException(
                        "oracle_insert_mode=APPEND_VALUES requires auto_commit=true.");
            }
            if (!config.get(JdbcSinkOptions.GENERATE_SINK_SQL)) {
                throw new OptionValidationException(
                        "oracle_insert_mode=APPEND_VALUES does not support custom query.");
            }
            if (config.get(JdbcSinkOptions.SUPPORT_UPSERT_BY_INSERT_ONLY)) {
                throw new OptionValidationException(
                        "oracle_insert_mode=APPEND_VALUES does not support insert-only upsert.");
            }
            return true;
        }
    }

    /**
     * Submission-time validator for {@code is_exactly_once=true}.
     *
     * <p>JDBC XA sink does not support retries; {@code max_retries} must be 0 when exactly-once is
     * enabled, otherwise duplicates may occur.
     */
    static class ExactlyOnceMaxRetriesValidator implements ConditionExtension<Boolean> {
        @Override
        public String description() {
            return "is_exactly_once=true requires max_retries=0";
        }

        @Override
        public boolean evaluate(ReadonlyConfig config, Boolean value)
                throws OptionValidationException {
            if (Boolean.TRUE.equals(value)) {
                int maxRetries = config.get(JdbcSinkOptions.MAX_RETRIES);
                if (maxRetries != 0) {
                    throw new OptionValidationException(
                            "JDBC XA sink requires max_retries equal to 0 when is_exactly_once=true, "
                                    + "otherwise it could cause duplicates.");
                }
            }
            return true;
        }
    }

    static class DuckLakeBulkWriteValidator implements ConditionExtension<Boolean> {
        @Override
        public String description() {
            return "ducklake_bulk_write requires an existing DuckLake table and insert-only writes";
        }

        @Override
        public boolean evaluate(ReadonlyConfig config, Boolean value)
                throws OptionValidationException {
            validateDuckLakeIgnoreInheritedKeys(config);
            if (!Boolean.TRUE.equals(value)) {
                return true;
            }
            if (!"org.duckdb.DuckDBDriver".equals(config.get(JdbcSinkOptions.DRIVER))) {
                throw new OptionValidationException(
                        "ducklake_bulk_write requires the DuckDB JDBC driver.");
            }
            if (!config.get(JdbcSinkOptions.GENERATE_SINK_SQL)
                    || StringUtils.isNotBlank(config.get(JdbcSinkOptions.QUERY))
                    || StringUtils.isBlank(config.get(JdbcSinkOptions.DATABASE))
                    || StringUtils.isBlank(config.get(JdbcSinkOptions.TABLE))) {
                throw new OptionValidationException(
                        "ducklake_bulk_write requires generate_sink_sql=true, database and table,"
                                + " without query.");
            }
            if (config.get(JdbcSinkOptions.SCHEMA_SAVE_MODE) != SchemaSaveMode.IGNORE
                    || config.get(JdbcSinkOptions.DATA_SAVE_MODE) != DataSaveMode.APPEND_DATA) {
                throw new OptionValidationException(
                        "ducklake_bulk_write requires schema_save_mode=IGNORE and"
                                + " data_save_mode=APPEND_DATA; the DuckLake table must exist.");
            }
            if (config.get(JdbcSinkOptions.IS_EXACTLY_ONCE)
                    || !config.get(JdbcSinkOptions.AUTO_COMMIT)
                    || config.get(JdbcSinkOptions.USE_COPY_STATEMENT)
                    || config.get(JdbcSinkOptions.SUPPORT_UPSERT_BY_INSERT_ONLY)
                    || config.get(JdbcSinkOptions.MAX_RETRIES) != 0
                    || config.get(JdbcSinkOptions.BATCH_SIZE) <= 0) {
                throw new OptionValidationException(
                        "ducklake_bulk_write requires auto_commit=true and does not support XA,"
                                + " COPY, upsert, max_retries>0, or batch_size<=0.");
            }
            return true;
        }
    }

    private static void validateDuckLakeIgnoreInheritedKeys(ReadonlyConfig config) {
        if (config.get(JdbcSinkOptions.DUCKLAKE_BULK_WRITE_IGNORE_INHERITED_KEYS)
                && !config.get(JdbcSinkOptions.DUCKLAKE_BULK_WRITE)) {
            throw new OptionValidationException(
                    "ducklake_bulk_write_ignore_inherited_keys requires ducklake_bulk_write=true.");
        }
    }
}
