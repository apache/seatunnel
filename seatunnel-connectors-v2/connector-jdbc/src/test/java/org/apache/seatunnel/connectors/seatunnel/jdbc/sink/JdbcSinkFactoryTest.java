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

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.TablePlaceholderProcessor;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.logging.Logger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

class JdbcSinkFactoryTest {

    private final JdbcSinkFactory factory = new JdbcSinkFactory();
    private final OptionRule rule = factory.optionRule();

    private void validate(Map<String, Object> config) {
        ConfigValidator.of(ReadonlyConfig.fromMap(config)).validate(rule);
    }

    private Map<String, Object> baseConfig() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("url", "jdbc:oracle:thin:@//localhost:1521/ORCL");
        cfg.put("driver", "oracle.jdbc.OracleDriver");
        cfg.put("schema_save_mode", "CREATE_SCHEMA_WHEN_NOT_EXIST");
        cfg.put("data_save_mode", "APPEND_DATA");
        cfg.put("generate_sink_sql", true);
        cfg.put("database", "ORCL");
        return cfg;
    }

    private Map<String, Object> cockroachConfig() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("url", "jdbc:postgresql://localhost:26257/defaultdb");
        cfg.put("driver", "org.postgresql.Driver");
        cfg.put("dialect", "CockroachDB");
        return cfg;
    }

    private CatalogTable createCatalogTable(boolean withPrimaryKey) {
        TableSchema.Builder schemaBuilder =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 22, false, null, "id"))
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 128, false, null, "name"));
        if (withPrimaryKey) {
            schemaBuilder.primaryKey(PrimaryKey.of("pk_id", Collections.singletonList("id")));
        }
        return CatalogTable.of(
                TableIdentifier.of("catalog", "ORCL", null, "TEST_TABLE"),
                schemaBuilder.build(),
                new HashMap<>(),
                new ArrayList<>(),
                null,
                "catalog");
    }

    private CatalogTable createCatalogTable(String tableName, List<String> primaryKeyColumns) {
        TableSchema.Builder schemaBuilder =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 22, false, null, "id"))
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 128, false, null, "name"))
                        .column(
                                PhysicalColumn.of(
                                        "DATA_SOURCE",
                                        BasicType.STRING_TYPE,
                                        32,
                                        false,
                                        null,
                                        "DATA_SOURCE"));
        if (primaryKeyColumns != null && !primaryKeyColumns.isEmpty()) {
            schemaBuilder.primaryKey(PrimaryKey.of("pk_id", primaryKeyColumns));
        }
        return CatalogTable.of(
                TableIdentifier.of("catalog", "ORCL", null, tableName),
                schemaBuilder.build(),
                new HashMap<>(),
                new ArrayList<>(),
                null,
                "catalog");
    }

    private ReadonlyConfig multiTableReadonlyConfig(Map<String, Object> primaryKeys) {
        Map<String, Object> cfg = baseConfig();
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", primaryKeys);
        cfg.put("multi_table_config", multiTableConfig);
        return ReadonlyConfig.fromMap(cfg);
    }

    /**
     * A table with a UNIQUE key on {@code name} (column 1) and deliberately no primary key: the
     * factory then takes {@code primary_keys} from the unique key, which is the fallback that the
     * routing tests below need. Adding a primary key would make them test the primary key path.
     */
    private CatalogTable createCatalogTableWithUniqueKeyOnName() {
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 22, false, null, "id"))
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 128, false, null, "name"))
                        .constraintKey(
                                ConstraintKey.of(
                                        ConstraintKey.ConstraintType.UNIQUE_KEY,
                                        "uk_name",
                                        Collections.singletonList(
                                                ConstraintKey.ConstraintKeyColumn.of(
                                                        "name", ConstraintKey.ColumnSortType.ASC))))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of("catalog", "ORCL", null, "TEST_TABLE"),
                schema,
                new HashMap<>(),
                new ArrayList<>(),
                null,
                "catalog");
    }

    /**
     * A source table with a primary key on {@code id} plus unique/index constraints, used to verify
     * which source constraints survive when the primary key is overridden.
     */
    private CatalogTable createCatalogTableWithSourceUniqueKeys() {
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 22, false, null, "id"))
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 128, false, null, "name"))
                        .column(
                                PhysicalColumn.of(
                                        "DATA_SOURCE",
                                        BasicType.STRING_TYPE,
                                        32,
                                        false,
                                        null,
                                        "DATA_SOURCE"))
                        .primaryKey(PrimaryKey.of("pk_id", Collections.singletonList("id")))
                        .constraintKey(uniqueKey("uk_name", "name"))
                        .constraintKey(uniqueKey("uk_name_data_source", "name", "DATA_SOURCE"))
                        .constraintKey(uniqueKey("uk_id", "id"))
                        .constraintKey(uniqueKey("uk_name_id", "name", "id"))
                        .constraintKey(
                                ConstraintKey.of(
                                        ConstraintKey.ConstraintType.INDEX_KEY,
                                        "idx_name",
                                        Collections.singletonList(
                                                ConstraintKey.ConstraintKeyColumn.of(
                                                        "name", ConstraintKey.ColumnSortType.ASC))))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of("catalog", "ORCL", null, "TEST_TABLE"),
                schema,
                new HashMap<>(),
                new ArrayList<>(),
                null,
                "catalog");
    }

    private static ConstraintKey uniqueKey(String name, String... columns) {
        return ConstraintKey.of(
                ConstraintKey.ConstraintType.UNIQUE_KEY,
                name,
                Arrays.stream(columns)
                        .map(
                                column ->
                                        ConstraintKey.ConstraintKeyColumn.of(
                                                column, ConstraintKey.ColumnSortType.ASC))
                        .collect(Collectors.toList()));
    }

    private static List<String> constraintNames(CatalogTable table) {
        return table.getTableSchema().getConstraintKeys().stream()
                .map(ConstraintKey::getConstraintName)
                .collect(Collectors.toList());
    }

    /**
     * Creates the sink as a job submission does: the option rule validates {@code cfg}, then {@code
     * factory.createSink} derives the effective key, so the sink sees the same {@code primary_keys}
     * and schema as at runtime.
     */
    private JdbcSink createJdbcSink(Map<String, Object> cfg, CatalogTable catalogTable) {
        ReadonlyConfig config = ReadonlyConfig.fromMap(cfg);
        ConfigValidator.of(config).validate(factory.optionRule());
        TableSinkFactoryContext context =
                new TableSinkFactoryContext(catalogTable, config, getClass().getClassLoader());
        return (JdbcSink) factory.createSink(context).createSink();
    }

    /**
     * Simulates the FactoryUtil.createAndPrepareSink entry path: OptionRule validation followed by
     * factory.createSink(context). This covers the real submission-time path end-to-end.
     */
    private TableSink createSinkViaFactoryContext(Map<String, Object> cfg, boolean withPrimaryKey) {
        ReadonlyConfig config = ReadonlyConfig.fromMap(cfg);
        ConfigValidator.of(config).validate(factory.optionRule());
        CatalogTable catalogTable = createCatalogTable(withPrimaryKey);
        TableSinkFactoryContext context =
                new TableSinkFactoryContext(catalogTable, config, getClass().getClassLoader());
        return factory.createSink(context);
    }

    @Test
    void testValidSinkConfig() {
        Assertions.assertDoesNotThrow(() -> validate(baseConfig()));
    }

    @Test
    void testOracleAppendValuesValidConfig() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("oracle_insert_mode", "APPEND_VALUES");
        cfg.put("generate_sink_sql", true);
        cfg.put("auto_commit", true);
        cfg.put("is_exactly_once", false);
        cfg.put("use_copy_statement", false);
        cfg.put("support_upsert_by_insert_only", false);
        Assertions.assertDoesNotThrow(() -> validate(cfg));
    }

    @Test
    void testExactlyOnceWithMaxRetriesZero() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("is_exactly_once", true);
        cfg.put("max_retries", 0);
        cfg.put("xa_data_source_class_name", "oracle.jdbc.xa.OracleXADataSource");
        Assertions.assertDoesNotThrow(() -> validate(cfg));
    }

    @Test
    void testOracleAppendValuesWithExactlyOnceFails() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("oracle_insert_mode", "APPEND_VALUES");
        cfg.put("generate_sink_sql", true);
        cfg.put("is_exactly_once", true);
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testOracleAppendValuesWithCopyStatementFails() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("oracle_insert_mode", "APPEND_VALUES");
        cfg.put("generate_sink_sql", true);
        cfg.put("use_copy_statement", true);
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testOracleAppendValuesWithAutoCommitFalseFails() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("oracle_insert_mode", "APPEND_VALUES");
        cfg.put("generate_sink_sql", true);
        cfg.put("auto_commit", false);
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testOracleAppendValuesWithCustomQueryFails() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("oracle_insert_mode", "APPEND_VALUES");
        cfg.put("generate_sink_sql", false);
        cfg.remove("database");
        cfg.put("query", "INSERT INTO t VALUES(?,?)");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testOracleAppendValuesWithInsertOnlyUpsertFails() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("oracle_insert_mode", "APPEND_VALUES");
        cfg.put("generate_sink_sql", true);
        cfg.put("support_upsert_by_insert_only", true);
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testExactlyOnceWithMaxRetriesNonZeroFails() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("is_exactly_once", true);
        cfg.put("max_retries", 3);
        cfg.put("xa_data_source_class_name", "oracle.jdbc.xa.OracleXADataSource");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testMissingUrlFails() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("driver", "oracle.jdbc.OracleDriver");
        cfg.put("schema_save_mode", "CREATE_SCHEMA_WHEN_NOT_EXIST");
        cfg.put("data_save_mode", "APPEND_DATA");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testMissingDriverFails() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("url", "jdbc:oracle:thin:@//localhost:1521/ORCL");
        cfg.put("schema_save_mode", "CREATE_SCHEMA_WHEN_NOT_EXIST");
        cfg.put("data_save_mode", "APPEND_DATA");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    /**
     * The strict unknown-key check used by {@code --check} and {@code --dry-run} only accepts keys
     * declared in the option rule, so every option the sink reads must be declared there.
     */
    @Test
    void testDocumentedSinkOptionsAreNotUnknownKeys() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("table", "TEST_TABLE");
        cfg.put("schema", "ST");
        cfg.put("properties", Collections.singletonMap("oracle.jdbc.timezoneAsRegion", "false"));
        cfg.put("connect_timeout_ms", 30000);
        cfg.put("socket_timeout_ms", 60000);
        cfg.put("decimal_type_narrowing", true);
        cfg.put("int_type_narrowing", true);
        cfg.put("handle_blob_as_string", false);
        cfg.put("use_kerberos", true);
        cfg.put("kerberos_principal", "seatunnel@EXAMPLE.COM");
        cfg.put("kerberos_keytab_path", "/etc/seatunnel.keytab");
        cfg.put("krb5_path", "/etc/krb5.conf");
        cfg.put("access_key_id", "ak");
        cfg.put("secret_access_key", "sk");
        cfg.put("region", "us-east-1");

        Assertions.assertDoesNotThrow(
                () ->
                        ConfigValidator.validateUnknownKeys(
                                ReadonlyConfig.fromMap(cfg), rule, "Jdbc"));
    }

    @Test
    void testUndeclaredSinkOptionIsUnknownKey() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("tabel", "TEST_TABLE");

        OptionValidationException exception =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.validateUnknownKeys(
                                        ReadonlyConfig.fromMap(cfg), rule, "Jdbc"));
        Assertions.assertTrue(exception.getMessage().contains("[tabel]"));
    }

    // ---- Entry-level regression tests through factory-context path ----

    @Test
    void testFactoryContextPathValidConfig() {
        Map<String, Object> cfg = baseConfig();
        Assertions.assertDoesNotThrow(() -> createSinkViaFactoryContext(cfg, false));
    }

    @Test
    void testFactoryContextPathAppendValuesValidConfig() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("oracle_insert_mode", "APPEND_VALUES");
        cfg.put("auto_commit", true);
        cfg.put("is_exactly_once", false);
        cfg.put("use_copy_statement", false);
        cfg.put("support_upsert_by_insert_only", false);
        Assertions.assertDoesNotThrow(() -> createSinkViaFactoryContext(cfg, false));
    }

    @Test
    void testFactoryContextPathAppendValuesWithExactlyOnceFails() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("oracle_insert_mode", "APPEND_VALUES");
        cfg.put("is_exactly_once", true);
        Assertions.assertThrows(
                OptionValidationException.class, () -> createSinkViaFactoryContext(cfg, false));
    }

    /**
     * Verifies the CatalogTable-derived primary keys + APPEND_VALUES scenario.
     *
     * <p>When the upstream CatalogTable carries a primary key but the user does not set {@code
     * primary_keys} in config, {@link JdbcSinkFactory#createSink} auto-populates primary_keys from
     * the catalog schema. The OptionRule validation passes because the primary_keys conflict cannot
     * be detected at config time (it depends on the catalog schema). The runtime guard in {@code
     * JdbcOutputFormatBuilder.validateOracleInsertMode} catches this case and rejects APPEND_VALUES
     * with non-empty primary keys.
     */
    @Test
    void testFactoryContextAppendValuesWithCatalogDerivedPrimaryKeys() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("oracle_insert_mode", "APPEND_VALUES");
        cfg.put("auto_commit", true);
        cfg.put("is_exactly_once", false);
        cfg.put("use_copy_statement", false);
        cfg.put("support_upsert_by_insert_only", false);

        Assertions.assertDoesNotThrow(
                () -> createSinkViaFactoryContext(cfg, true),
                "Factory-level validation and createSink should succeed even when "
                        + "CatalogTable has primary keys; the PK + APPEND_VALUES conflict "
                        + "is guarded at runtime by JdbcOutputFormatBuilder.validateOracleInsertMode");
    }

    @Test
    void testMultiTableConfigWithoutPrimaryKeysFailsOptionValidation() {
        Map<String, Object> cfg = baseConfig();
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_key", Collections.singletonMap("^TEST_.*$", "id"));
        cfg.put("multi_table_config", multiTableConfig);

        OptionValidationException exception =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () -> createSinkViaFactoryContext(cfg, true));
        Assertions.assertTrue(
                exception.getMessage().contains("multi_table_config.primary_keys"),
                "The error must name the missing option, but was: " + exception.getMessage());
    }

    @Test
    void testMultiTableConfigWithEmptyPrimaryKeysFailsOptionValidation() {
        Map<String, Object> cfg = baseConfig();
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", Collections.emptyMap());
        cfg.put("multi_table_config", multiTableConfig);

        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testMultiTableConfigWithNonMapPrimaryKeysFailsOptionValidation() {
        Map<String, Object> cfg = baseConfig();
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", Collections.singletonList("id"));
        cfg.put("multi_table_config", multiTableConfig);

        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testMultiTableConfigWithPrimaryKeysPassesOptionValidation() {
        Map<String, Object> cfg = baseConfig();
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put(
                "primary_keys",
                Collections.singletonMap("^TEST_.*$", Collections.singletonList("id")));
        cfg.put("multi_table_config", multiTableConfig);

        Assertions.assertDoesNotThrow(() -> validate(cfg));
    }

    @Test
    void testEmptyMultiTableConfigSkipsOptionValidation() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("multi_table_config", Collections.emptyMap());

        Assertions.assertDoesNotThrow(
                () -> validate(cfg), "An empty multi_table_config is not a customization request");
    }

    @Test
    void testResolveMultiTablePrimaryKeysMapped() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Arrays.asList("${primary_key}", "DATA_SOURCE"));
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        Optional<List<String>> resolved = factory.resolveMultiTablePrimaryKeys(config, table);

        Assertions.assertTrue(resolved.isPresent());
        Assertions.assertEquals(Arrays.asList("id", "DATA_SOURCE"), resolved.get());
    }

    @Test
    void testResolveMultiTablePrimaryKeysUnmatched() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^OTHER_.*$", Arrays.asList("id_txn_ctrl"));
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        Assertions.assertFalse(factory.resolveMultiTablePrimaryKeys(config, table).isPresent());
    }

    @Test
    void testResolveMultiTablePrimaryKeysMissingPrimaryKeyFails() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Arrays.asList("${primary_key}", "DATA_SOURCE"));
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.emptyList());

        Assertions.assertThrows(
                JdbcConnectorException.class,
                () -> factory.resolveMultiTablePrimaryKeys(config, table));
    }

    @Test
    void testMultiTableConfigWithEmptyKeyListFails() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Collections.emptyList());
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        JdbcConnectorException exception =
                Assertions.assertThrows(
                        JdbcConnectorException.class,
                        () -> factory.resolveMultiTablePrimaryKeys(config, table));
        Assertions.assertEquals(
                JdbcConnectorErrorCode.INVALID_MULTI_TABLE_CONFIG,
                exception.getSeaTunnelErrorCode());
        Assertions.assertTrue(exception.getMessage().contains("does not contain any column"));
    }

    @Test
    void testMultiTableConfigWithBlankStringValueFails() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", "   ");
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        JdbcConnectorException exception =
                Assertions.assertThrows(
                        JdbcConnectorException.class,
                        () -> factory.resolveMultiTablePrimaryKeys(config, table));
        Assertions.assertEquals(
                JdbcConnectorErrorCode.INVALID_MULTI_TABLE_CONFIG,
                exception.getSeaTunnelErrorCode());
    }

    @Test
    void testMultiTableConfigWithBlankKeyFails() {
        Map<String, Object> cfg = baseConfig();
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Collections.singletonList(""));
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", primaryKeys);
        cfg.put("multi_table_config", multiTableConfig);

        JdbcConnectorException exception =
                Assertions.assertThrows(
                        JdbcConnectorException.class, () -> createSinkViaFactoryContext(cfg, true));
        Assertions.assertEquals(
                JdbcConnectorErrorCode.INVALID_MULTI_TABLE_CONFIG,
                exception.getSeaTunnelErrorCode());
    }

    @Test
    void testMultiTableConfigWithNullKeyFails() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Collections.singletonList(null));
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        JdbcConnectorException exception =
                Assertions.assertThrows(
                        JdbcConnectorException.class,
                        () -> factory.resolveMultiTablePrimaryKeys(config, table));
        Assertions.assertEquals(
                JdbcConnectorErrorCode.INVALID_MULTI_TABLE_CONFIG,
                exception.getSeaTunnelErrorCode());
        Assertions.assertTrue(exception.getMessage().contains("only strings are allowed"));
    }

    @Test
    void testMultiTableConfigWithNonStringKeyFails() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Collections.singletonList(123));
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        JdbcConnectorException exception =
                Assertions.assertThrows(
                        JdbcConnectorException.class,
                        () -> factory.resolveMultiTablePrimaryKeys(config, table));
        Assertions.assertEquals(
                JdbcConnectorErrorCode.INVALID_MULTI_TABLE_CONFIG,
                exception.getSeaTunnelErrorCode());
    }

    @Test
    void testMultiTableConfigWithNonListNonStringValueFails() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", 42);
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        JdbcConnectorException exception =
                Assertions.assertThrows(
                        JdbcConnectorException.class,
                        () -> factory.resolveMultiTablePrimaryKeys(config, table));
        Assertions.assertEquals(
                JdbcConnectorErrorCode.INVALID_MULTI_TABLE_CONFIG,
                exception.getSeaTunnelErrorCode());
        Assertions.assertTrue(exception.getMessage().contains("must be a string or a list"));
    }

    @Test
    void testMultiTableConfigWithNullValueFails() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", null);
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        JdbcConnectorException exception =
                Assertions.assertThrows(
                        JdbcConnectorException.class,
                        () -> factory.resolveMultiTablePrimaryKeys(config, table));
        Assertions.assertEquals(
                JdbcConnectorErrorCode.INVALID_MULTI_TABLE_CONFIG,
                exception.getSeaTunnelErrorCode());
    }

    @Test
    void testMultiTableConfigWithCommaSeparatedStringValue() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", "id, DATA_SOURCE");
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        Assertions.assertEquals(
                Arrays.asList("id", "DATA_SOURCE"),
                factory.resolveMultiTablePrimaryKeys(config, table).get());
    }

    /**
     * Guards the reported runtime failure: an empty key list used to pass validation, reach {@code
     * JdbcSink#createWriter} and throw {@code IndexOutOfBoundsException} for the first key column.
     * It must fail during sink creation with the connector error code instead.
     */
    @Test
    void testFactoryContextWithEmptyKeyListFailsBeforeWriterIsCreated() {
        Map<String, Object> cfg = baseConfig();
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Collections.emptyList());
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", primaryKeys);
        cfg.put("multi_table_config", multiTableConfig);

        JdbcConnectorException exception =
                Assertions.assertThrows(
                        JdbcConnectorException.class, () -> createSinkViaFactoryContext(cfg, true));
        Assertions.assertEquals(
                JdbcConnectorErrorCode.INVALID_MULTI_TABLE_CONFIG,
                exception.getSeaTunnelErrorCode());
    }

    @Test
    void testResolveMultiTablePrimaryKeysFirstMatchWins() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Arrays.asList("id"));
        primaryKeys.put("^T.*$", Arrays.asList("other"));
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        Assertions.assertEquals(
                Collections.singletonList("id"),
                factory.resolveMultiTablePrimaryKeys(config, table).get());
    }

    /**
     * Parses the same option from a real HOCON string (like the engine does) and keeps the pattern
     * set non-alphabetical on purpose: {@code ^table.*$} is declared last although it matches first
     * alphabetically, so a map that does not preserve the declaration order makes it win for both
     * tables and fails this test.
     */
    @Test
    void testResolveMultiTablePrimaryKeysFromHoconFirstMatchWins() {
        // Shaped like the config file used by the E2E test. The SeaTunnel HOCON parser turns a top
        // level `sink` block into a list whose entries carry `plugin_name`, hence the list access.
        Config hoconConfig =
                ConfigFactory.parseString(
                        "sink {\n"
                                + "  Jdbc {\n"
                                + "    url = \"jdbc:mysql://localhost:3306/seatunnel\"\n"
                                + "    database = \"sink\"\n"
                                + "    table = \"${table_name}\"\n"
                                + "    generate_sink_sql = true\n"
                                + "    primary_keys = [\"c_bigint\"]\n"
                                + "    multi_table_config {\n"
                                + "      primary_keys {\n"
                                + "        \"^table2$\" = [\"c_mediumint\"]\n"
                                + "        \"^table1$\" = [\"c_int\", \"c_integer\"]\n"
                                + "        \"^table.*$\" = [\"c_smallint\"]\n"
                                + "      }\n"
                                + "    }\n"
                                + "  }\n"
                                + "}");
        ReadonlyConfig sinkConfig =
                ReadonlyConfig.fromConfig(hoconConfig.getConfigList("sink").get(0));

        Assertions.assertEquals(
                Arrays.asList("c_int", "c_integer"),
                factory.resolveMultiTablePrimaryKeys(
                                sinkConfig,
                                createCatalogTable("table1", Collections.singletonList("id")))
                        .get());
        Assertions.assertEquals(
                Collections.singletonList("c_mediumint"),
                factory.resolveMultiTablePrimaryKeys(
                                sinkConfig,
                                createCatalogTable("table2", Collections.singletonList("id")))
                        .get());
    }

    @Test
    void testResolveMultiTablePrimaryKeysStringValue() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", "id, DATA_SOURCE");
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        Assertions.assertEquals(
                Arrays.asList("id", "DATA_SOURCE"),
                factory.resolveMultiTablePrimaryKeys(config, table).get());
    }

    @Test
    void testResolveMultiTablePrimaryKeysInvalidRegexFails() {
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^[unclosed", Arrays.asList("id"));
        ReadonlyConfig config = multiTableReadonlyConfig(primaryKeys);
        CatalogTable table = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));

        Assertions.assertThrows(
                JdbcConnectorException.class,
                () -> factory.resolveMultiTablePrimaryKeys(config, table));
    }

    @Test
    void testCompilePatternCachesCompiledPattern() {
        Pattern first = factory.compilePattern("^TEST_.*$");
        Pattern second = factory.compilePattern("^TEST_.*$");

        Assertions.assertSame(first, second);
    }

    @Test
    void testCompilePatternInvalidFails() {
        Assertions.assertThrows(
                JdbcConnectorException.class, () -> factory.compilePattern("^[unclosed"));
    }

    @Test
    void testFactoryContextWithMultiTableConfigInvalidColumnFails() {
        Map<String, Object> cfg = baseConfig();
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Arrays.asList("id", ""));
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", primaryKeys);
        cfg.put("multi_table_config", multiTableConfig);

        Assertions.assertThrows(
                JdbcConnectorException.class, () -> createSinkViaFactoryContext(cfg, true));
    }

    @Test
    void testFactoryContextWithMultiTableConfigValid() {
        Map<String, Object> cfg = baseConfig();
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Arrays.asList("${primary_key}", "DATA_SOURCE"));
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", primaryKeys);
        cfg.put("multi_table_config", multiTableConfig);

        Assertions.assertDoesNotThrow(() -> createSinkViaFactoryContext(cfg, true));
    }

    /**
     * The patterns must match the upstream table name even when the resolved sink table name
     * differs, e.g. via a static {@code table} remap. Otherwise the mapping silently falls back to
     * catalog metadata and the wrong key columns end up in the generated SQL.
     */
    @Test
    void testFactoryContextWithMultiTableConfigMatchesUpstreamTableName() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("table", "target_TEST_TABLE");

        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_TABLE$", Collections.singletonList("id"));
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", primaryKeys);
        cfg.put("multi_table_config", multiTableConfig);

        TableSink tableSink = createSinkViaFactoryContext(cfg, false);
        SeaTunnelSink<?, ?, ?, ?> sink = tableSink.createSink();
        CatalogTable writeTable = sink.getWriteCatalogTable().get();

        Assertions.assertNotNull(writeTable.getTableSchema().getPrimaryKey());
        Assertions.assertEquals(
                Collections.singletonList("id"),
                writeTable.getTableSchema().getPrimaryKey().getColumnNames());
    }

    /**
     * Guards the legacy top-level {@code primary_keys} branch: it keeps rebuilding the catalog
     * primary key without rewriting the option value and without applying the new column
     * validation, which is what this branch did before {@code multi_table_config} was added.
     */
    @Test
    void testLegacyPrimaryKeysStillRebuildCatalogPrimaryKey() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("primary_keys", Collections.singletonList("name"));

        TableSink tableSink = createSinkViaFactoryContext(cfg, false);
        SeaTunnelSink<?, ?, ?, ?> sink = tableSink.createSink();
        CatalogTable writeTable = sink.getWriteCatalogTable().get();

        Assertions.assertNotNull(writeTable.getTableSchema().getPrimaryKey());
        Assertions.assertEquals(
                Collections.singletonList("name"),
                writeTable.getTableSchema().getPrimaryKey().getColumnNames());
    }

    /**
     * A mapped primary key that extends a source unique key must not keep that narrower unique key
     * on the target table: with {@code UNIQUE(name)} still present, an upsert from another data
     * source with the same {@code name} would overwrite the existing row instead of inserting a new
     * one. Unique keys covered by the new primary key (narrower or equal) are dropped; other
     * constraints are kept.
     */
    @Test
    void testMultiTableConfigDropsSourceUniqueKeysCoveredByMappedPrimaryKey() {
        Map<String, Object> cfg = baseConfig();
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_TABLE$", Arrays.asList("name", "DATA_SOURCE"));
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", primaryKeys);
        cfg.put("multi_table_config", multiTableConfig);

        JdbcSink sink = createJdbcSink(cfg, createCatalogTableWithSourceUniqueKeys());
        CatalogTable writeTable = sink.getWriteCatalogTable().get();

        Assertions.assertEquals(
                Arrays.asList("name", "DATA_SOURCE"),
                writeTable.getTableSchema().getPrimaryKey().getColumnNames());
        List<String> constraints = constraintNames(writeTable);
        Assertions.assertFalse(
                constraints.contains("uk_name"),
                "UNIQUE(name) is narrower than the mapped primary key and must be dropped");
        Assertions.assertFalse(
                constraints.contains("uk_name_data_source"),
                "UNIQUE(name, DATA_SOURCE) equals the mapped primary key and must be dropped");
        Assertions.assertTrue(
                constraints.contains("uk_id"),
                "UNIQUE(id) is not covered by the mapped primary key and must be kept");
        Assertions.assertTrue(
                constraints.contains("uk_name_id"),
                "UNIQUE(name, id) is not fully covered by the mapped primary key and must be kept");
        Assertions.assertTrue(constraints.contains("idx_name"), "A non-unique index must be kept");
    }

    /**
     * The legacy top-level primary_keys fallback keeps the original DDL behaviour: the catalog
     * primary key is rebuilt, but every source constraint (including unique keys covered by the new
     * primary key) is still copied unchanged.
     */
    @Test
    void testTopLevelPrimaryKeysKeepSourceUniqueKeysOnLegacyFallback() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("primary_keys", Arrays.asList("name", "DATA_SOURCE"));

        JdbcSink sink = createJdbcSink(cfg, createCatalogTableWithSourceUniqueKeys());
        CatalogTable writeTable = sink.getWriteCatalogTable().get();

        Assertions.assertEquals(
                Arrays.asList("name", "DATA_SOURCE"),
                writeTable.getTableSchema().getPrimaryKey().getColumnNames());
        List<String> constraints = constraintNames(writeTable);
        Assertions.assertTrue(
                constraints.contains("uk_name"), "Legacy fallback keeps the source constraints");
        Assertions.assertTrue(constraints.contains("uk_name_data_source"));
        Assertions.assertTrue(constraints.contains("uk_id"));
        Assertions.assertTrue(constraints.contains("uk_name_id"));
        Assertions.assertTrue(constraints.contains("idx_name"));
    }

    /**
     * A multi_table_config mapping that does not match the table falls back to the legacy path, so
     * the source constraints are preserved as before and the configured top-level primary_keys is
     * applied.
     */
    @Test
    void testUnmatchedMultiTableConfigKeepsSourceUniqueKeysOnFallback() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("primary_keys", Arrays.asList("name", "DATA_SOURCE"));
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^OTHER_TABLE$", Arrays.asList("name", "DATA_SOURCE"));
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", primaryKeys);
        cfg.put("multi_table_config", multiTableConfig);

        JdbcSink sink = createJdbcSink(cfg, createCatalogTableWithSourceUniqueKeys());
        CatalogTable writeTable = sink.getWriteCatalogTable().get();

        Assertions.assertEquals(
                Arrays.asList("name", "DATA_SOURCE"),
                writeTable.getTableSchema().getPrimaryKey().getColumnNames());
        List<String> constraints = constraintNames(writeTable);
        Assertions.assertTrue(constraints.contains("uk_name"));
        Assertions.assertTrue(constraints.contains("uk_name_data_source"));
        Assertions.assertTrue(constraints.contains("uk_id"));
        Assertions.assertTrue(constraints.contains("uk_name_id"));
        Assertions.assertTrue(constraints.contains("idx_name"));
    }

    /** Without an explicit primary key override, the source schema and its constraints are kept. */
    @Test
    void testSourceConstraintsAreKeptWhenPrimaryKeyIsNotOverridden() {
        Map<String, Object> cfg = baseConfig();

        JdbcSink sink = createJdbcSink(cfg, createCatalogTableWithSourceUniqueKeys());
        CatalogTable writeTable = sink.getWriteCatalogTable().get();

        Assertions.assertEquals(
                Collections.singletonList("id"),
                writeTable.getTableSchema().getPrimaryKey().getColumnNames());
        List<String> constraints = constraintNames(writeTable);
        Assertions.assertTrue(constraints.contains("uk_name"));
        Assertions.assertTrue(constraints.contains("uk_name_data_source"));
        Assertions.assertTrue(constraints.contains("uk_id"));
        Assertions.assertTrue(constraints.contains("uk_name_id"));
        Assertions.assertTrue(constraints.contains("idx_name"));
    }

    /**
     * Pins the order between the engine-level TablePlaceholder pass and the connector-level
     * expansion. The engine pass rewrites only top-level {@code String} values and single-element
     * {@code String} lists, so a top-level {@code primary_keys = ["${primary_key}"]} is expanded
     * there, while the nested {@code multi_table_config.primary_keys} map reaches the sink
     * untouched and is expanded afterwards by {@link JdbcSinkFactory#resolveMultiTablePrimaryKeys}.
     */
    @Test
    void testPlaceholderOrderBetweenEngineAndConnectorPasses() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("primary_keys", Collections.singletonList("${primary_key}"));
        Map<String, Object> primaryKeys = new LinkedHashMap<>();
        primaryKeys.put("^TEST_.*$", Arrays.asList("${primary_key}", "DATA_SOURCE"));
        Map<String, Object> multiTableConfig = new LinkedHashMap<>();
        multiTableConfig.put("primary_keys", primaryKeys);
        cfg.put("multi_table_config", multiTableConfig);

        CatalogTable upstream = createCatalogTable("TEST_TABLE", Collections.singletonList("id"));
        ReadonlyConfig afterEnginePass =
                TablePlaceholderProcessor.replaceTablePlaceholder(
                        ReadonlyConfig.fromMap(cfg), upstream);

        // The engine pass expands the top-level single-element placeholder list ...
        Assertions.assertEquals(
                Collections.singletonList("id"), afterEnginePass.get(JdbcSinkOptions.PRIMARY_KEYS));
        // ... leaves the nested multi_table_config map untouched ...
        Map<?, ?> nestedPrimaryKeys =
                (Map<?, ?>)
                        afterEnginePass.get(JdbcSinkOptions.MULTI_TABLE_CONFIG).get("primary_keys");
        Assertions.assertEquals(
                Arrays.asList("${primary_key}", "DATA_SOURCE"), nestedPrimaryKeys.get("^TEST_.*$"));
        // ... and the connector expands it afterwards, per matched table.
        Assertions.assertEquals(
                Arrays.asList("id", "DATA_SOURCE"),
                factory.resolveMultiTablePrimaryKeys(afterEnginePass, upstream).get());
    }

    @Test
    void cockroachDoesNotAdvertiseSchemaEvolutionWhilePostgresStillDoes() {
        Map<String, Object> cfg = cockroachConfig();
        JdbcSink cockroach = (JdbcSink) createSinkViaFactoryContext(cfg, true).createSink();
        Assertions.assertTrue(cockroach.supports().isEmpty());

        cfg.put("dialect", "Postgres");
        JdbcSink postgres = (JdbcSink) createSinkViaFactoryContext(cfg, true).createSink();
        Assertions.assertTrue(postgres.supports().contains(SchemaChangeType.ADD_COLUMN));
    }

    @Test
    void cockroachRejectsSaveModesThatWouldOtherwiseBeSkipped() {
        Map<String, Object> cfg = cockroachConfig();
        cfg.put("schema_save_mode", "IGNORE");
        Assertions.assertDoesNotThrow(() -> createSinkViaFactoryContext(cfg, true));
        cfg.put("custom_sql", "DELETE FROM public.target");

        for (String dataMode :
                new String[] {"DROP_DATA", "CUSTOM_PROCESSING", "ERROR_WHEN_DATA_EXISTS"}) {
            cfg.put("data_save_mode", dataMode);
            Assertions.assertThrows(
                    JdbcConnectorException.class, () -> createSinkViaFactoryContext(cfg, true));
        }
        cfg.put("data_save_mode", "APPEND_DATA");
        for (String schemaMode : new String[] {"RECREATE_SCHEMA", "ERROR_WHEN_SCHEMA_NOT_EXIST"}) {
            cfg.put("schema_save_mode", schemaMode);
            Assertions.assertThrows(
                    JdbcConnectorException.class, () -> createSinkViaFactoryContext(cfg, true));
        }
    }

    /**
     * A table with only a UNIQUE key gets {@code primary_keys} from it, so the sink upserts by that
     * column. Its writers must route by the same column, or the changes of one row could reach
     * different writers when {@code multi_table_sink_replica} is above 1.
     */
    @Test
    void testUniqueKeyOnlyTableRoutesByItsUniqueColumn() {
        JdbcSink sink = createJdbcSink(baseConfig(), createCatalogTableWithUniqueKeyOnName());

        Assertions.assertEquals(1, sink.routingKeyIndex().get());
    }

    @Test
    void testRoutingKeyFollowsConfiguredPrimaryKeysAndIsEmptyWithoutAnyKey() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("primary_keys", Arrays.asList("name"));
        Assertions.assertEquals(
                1, createJdbcSink(cfg, createCatalogTable(false)).routingKeyIndex().get());

        Assertions.assertFalse(
                createJdbcSink(baseConfig(), createCatalogTable(false))
                        .routingKeyIndex()
                        .isPresent());
        Assertions.assertEquals(
                0, createJdbcSink(baseConfig(), createCatalogTable(true)).routingKeyIndex().get());
    }

    /**
     * Configured {@code primary_keys} replace the primary key of the table for upserts, so the
     * writers route by them too, not by the primary key of the table.
     */
    @Test
    void testConfiguredPrimaryKeysRouteInsteadOfThePrimaryKeyOfTheTable() {
        Map<String, Object> cfg = baseConfig();
        cfg.put("primary_keys", Arrays.asList("name"));

        Assertions.assertEquals(
                1, createJdbcSink(cfg, createCatalogTable(true)).routingKeyIndex().get());
    }

    /**
     * A custom query writes to a table chosen by the user, not to the upstream table that {@link
     * JdbcSinkFactory} copies into {@code database}/{@code table} when they are not configured. A
     * failed insert into {@code sales.orders} from an upstream {@code source_db.customers} must
     * keep the legacy batch-failure message instead of naming the source as the destination.
     */
    @Test
    void testCustomQueryBatchFailureDoesNotLabelTheUpstreamTable() throws Exception {
        SQLException batchFailure = new SQLException("Table 'sales.orders' doesn't exist", "42S02");
        StubDriver.connection = failingConnection(batchFailure);

        Map<String, Object> cfg = new HashMap<>();
        cfg.put("url", "jdbc:stub:custom-query");
        cfg.put("driver", StubDriver.class.getName());
        cfg.put("schema_save_mode", "CREATE_SCHEMA_WHEN_NOT_EXIST");
        cfg.put("data_save_mode", "APPEND_DATA");
        cfg.put("generate_sink_sql", false);
        cfg.put("query", "INSERT INTO sales.orders (id, name) VALUES (:id, :name)");

        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 22, false, null, "id"))
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 128, false, null, "name"))
                        .build();
        CatalogTable upstream =
                CatalogTable.of(
                        TableIdentifier.of("catalog", "source_db", null, "customers"),
                        schema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        null,
                        "catalog");

        JdbcSink sink = createJdbcSink(cfg, upstream);
        JdbcSinkWriter writer = (JdbcSinkWriter) sink.createWriter(null);
        writer.outputFormat.open();
        writer.outputFormat.writeRecord(new SeaTunnelRow(new Object[] {1L, "alice"}));

        JdbcConnectorException exception =
                Assertions.assertThrows(JdbcConnectorException.class, writer.outputFormat::flush);

        Assertions.assertEquals(
                CommonErrorCodeDeprecated.FLUSH_DATA_FAILED, exception.getSeaTunnelErrorCode());
        Assertions.assertSame(batchFailure, exception.getCause());
        Assertions.assertEquals(
                CommonErrorCodeDeprecated.FLUSH_DATA_FAILED.getErrorMessage(),
                exception.getMessage());
        Assertions.assertFalse(exception.getMessage().contains("source_db.customers"));
    }

    private static Connection failingConnection(SQLException batchFailure) throws SQLException {
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        Mockito.when(connection.prepareStatement(Mockito.anyString())).thenReturn(statement);
        Mockito.when(statement.executeBatch()).thenThrow(batchFailure);
        return connection;
    }

    /** A minimal public JDBC driver so the sink opens a mocked connection without a database. */
    public static class StubDriver implements Driver {
        private static Connection connection;

        @Override
        public Connection connect(String url, Properties info) {
            return connection;
        }

        @Override
        public boolean acceptsURL(String url) {
            return url != null && url.startsWith("jdbc:stub:");
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
            return new DriverPropertyInfo[0];
        }

        @Override
        public int getMajorVersion() {
            return 1;
        }

        @Override
        public int getMinorVersion() {
            return 0;
        }

        @Override
        public boolean jdbcCompliant() {
            return false;
        }

        @Override
        public Logger getParentLogger() throws SQLFeatureNotSupportedException {
            throw new SQLFeatureNotSupportedException();
        }
    }
}
