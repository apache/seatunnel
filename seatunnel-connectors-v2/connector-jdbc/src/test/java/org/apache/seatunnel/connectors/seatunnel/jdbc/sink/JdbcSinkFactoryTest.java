/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with the
 * License.  You may obtain a copy of the License at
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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkOptions;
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
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Logger;

class JdbcSinkFactoryTest {

    private final JdbcSinkFactory factory = new JdbcSinkFactory();
    private final OptionRule rule = factory.optionRule();

    @Test
    void testSupportsNewlyCreatedTable() {
        Assertions.assertTrue(factory.supportsNewlyCreatedTable());
        Map<String, Object> config = baseConfig();
        Assertions.assertTrue(factory.supportsNewlyCreatedTable(ReadonlyConfig.fromMap(config)));

        config.put(JdbcSinkOptions.IS_EXACTLY_ONCE.key(), true);
        Assertions.assertFalse(factory.supportsNewlyCreatedTable(ReadonlyConfig.fromMap(config)));

        config.put(JdbcSinkOptions.IS_EXACTLY_ONCE.key(), false);
        config.put(JdbcSinkOptions.QUERY.key(), "INSERT INTO target (id) VALUES (:id)");
        Assertions.assertFalse(factory.supportsNewlyCreatedTable(ReadonlyConfig.fromMap(config)));

        config.remove(JdbcSinkOptions.QUERY.key());
        config.remove(JdbcSinkOptions.GENERATE_SINK_SQL.key());
        Assertions.assertFalse(factory.supportsNewlyCreatedTable(ReadonlyConfig.fromMap(config)));
    }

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

    /**
     * Verifies that runtime-created tables reuse the same database override and naming rules as the
     * startup table template.
     */
    @Test
    void testResolveSinkTableUsesDynamicNamingRules() {
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(
                        new HashMap<String, Object>() {
                            {
                                put(JdbcSinkOptions.DATABASE.key(), "target_db");
                                put(JdbcSinkOptions.TABLE_PREFIX.key(), "ods_");
                                put(JdbcSinkOptions.TABLE_SUFFIX.key(), "_sync");
                            }
                        });
        CatalogTable sourceTable =
                CatalogTable.of(
                        TableIdentifier.of("mysql", "source_db", null, "orders"),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.builder()
                                                .name("id")
                                                .dataType(BasicType.INT_TYPE)
                                                .build())
                                .primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")))
                                .build(),
                        new HashMap<>(),
                        Collections.emptyList(),
                        null);

        JdbcSinkFactory.ResolvedSinkTable resolvedSinkTable =
                JdbcSinkFactory.resolveSinkTable(config, sourceTable);

        Assertions.assertEquals(
                TablePath.of("target_db", "ods_orders_sync"),
                resolvedSinkTable.getCatalogTable().getTablePath());
        Assertions.assertEquals(
                "ods_orders_sync", resolvedSinkTable.getOptions().get(JdbcSinkOptions.TABLE));
        Assertions.assertEquals(
                "target_db", resolvedSinkTable.getOptions().get(JdbcSinkOptions.DATABASE));
        Assertions.assertEquals(
                Collections.singletonList("id"),
                resolvedSinkTable
                        .getCatalogTable()
                        .getTableSchema()
                        .getPrimaryKey()
                        .getColumnNames());
    }

    @Test
    void testResolveSinkTableExplicitEmptyPrimaryKeysInheritsSourcePrimaryKey() {
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(
                        new HashMap<String, Object>() {
                            {
                                put(JdbcSinkOptions.PRIMARY_KEYS.key(), "[]");
                            }
                        });

        JdbcSinkFactory.ResolvedSinkTable resolvedSinkTable =
                JdbcSinkFactory.resolveSinkTable(config, createCatalogTable(true));

        List<String> expectedKeys =
                createCatalogTable(true).getTableSchema().getPrimaryKey().getColumnNames();
        Assertions.assertEquals(
                expectedKeys, resolvedSinkTable.getOptions().get(JdbcSinkOptions.PRIMARY_KEYS));
        Assertions.assertEquals(
                expectedKeys,
                resolvedSinkTable
                        .getCatalogTable()
                        .getTableSchema()
                        .getPrimaryKey()
                        .getColumnNames());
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
