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

package org.apache.seatunnel.connectors.seatunnel.jdbc;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.sqlserver.SqlServerCatalog;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.sqlserver.SqlServerURLParser;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.JdbcOutputFormat;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.JdbcOutputFormatBuilder;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.SimpleJdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.sqlserver.SqlServerDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.SqlserverBulkCopyBatchStatementExecutor;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MSSQLServerContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.DockerLoggerFactory;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

public class JdbcSqlServerIT extends AbstractJdbcIT {

    private static final String SQLSERVER_IMAGE = "mcr.microsoft.com/mssql/server:2022-latest";
    private static final String SQLSERVER_CONTAINER_HOST = "sqlserver";
    private static final String SQLSERVER_SOURCE = "source";
    private static final String SQLSERVER_SINK = "sink";
    private static final String SQLSERVER_DATABASE = "master";
    private static final String SQLSERVER_SCHEMA = "dbo";
    private static final String SQLSERVER_CATALOG_DATABASE = "catalog_test";
    private static final String VIEW_SOURCE = "e2e_view_source";
    private static final String VIEW_SINK = "e2e_view_sink";
    private static final List<String> VIEW_COLUMNS =
            Arrays.asList("BIGINT_TEST", "INT_TEST", "DATE_TEST");
    private static final int SQLSERVER_CONTAINER_PORT = 1433;
    private static final String SQLSERVER_URL =
            "jdbc:sqlserver://"
                    + AbstractJdbcIT.HOST
                    + ":%s;encrypt=false;databaseName="
                    + SQLSERVER_DATABASE;
    private static final String DRIVER_CLASS = "com.microsoft.sqlserver.jdbc.SQLServerDriver";
    private static final List<String> CONFIG_FILE =
            Lists.newArrayList("/jdbc_sqlserver_source_to_sink.conf");
    private static final String BULK_COPY_NATIVE_TEMPORAL_CONFIG =
            "/jdbc_sqlserver_source_to_sink_use_copy.conf";
    private static final String BULK_COPY_DEFAULT_TEMPORAL_CONFIG =
            "/jdbc_sqlserver_source_to_sink_use_copy_default_temporal.conf";
    private static final String BULK_COPY_TEMPORAL_SINK = "test_copy_temporal_sink";
    private static final String SPARK_COMPATIBLE_DATETIME2 = "2026-01-02T03:04:05.247571";
    private static final String BULK_COPY_COLUMNS =
            "INT_IDENTITY_TEST, BIGINT_TEST, BINARY_TEST, BIT_TEST, CHAR_TEST, DATE_TEST, DATETIME_TEST, DATETIME2_TEST, DECIMAL_TEST, FLOAT_TEST, INT_TEST, MONEY_TEST, NCHAR_TEST, NUMERIC_TEST, NVARCHAR_TEST, REAL_TEST, SMALLINT_TEST, SMALLMONEY_TEST, TIME_TEST, TINYINT_TEST, VARBINARY_TEST, VARCHAR_TEST, DATETIMEOFFSET_TEST, IMAGE_TEST, NTEXT_TEST, NVARCHAR_MAX_TEST, TEXT_TEST, UNIQUEIDENTIFIER_TEST, VARBINARY_MAX_TEST, VARCHAR_MAX_TEST, XML_TEST, UDT_TEST";
    private static final String CREATE_SQL =
            "CREATE TABLE %s (\n"
                    + "\tINT_IDENTITY_TEST int identity,\n"
                    + "\tBIGINT_TEST bigint NOT NULL,\n"
                    + "\tBINARY_TEST binary(255) NULL,\n"
                    + "\tBIT_TEST bit NULL,\n"
                    + "\tCHAR_TEST char(255) COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tDATE_TEST date NULL,\n"
                    + "\tDATETIME_TEST datetime NULL,\n"
                    + "\tDATETIME2_TEST datetime2 NULL,\n"
                    + "\tDATETIMEOFFSET_TEST datetimeoffset NULL,\n"
                    + "\tDECIMAL_TEST decimal(18,2) NULL,\n"
                    + "\tFLOAT_TEST float NULL,\n"
                    + "\tIMAGE_TEST image NULL,\n"
                    + "\tINT_TEST int NULL,\n"
                    + "\tMONEY_TEST money NULL,\n"
                    + "\tNCHAR_TEST nchar(1) COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tNTEXT_TEST ntext COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tNUMERIC_TEST numeric(18,2) NULL,\n"
                    + "\tNVARCHAR_TEST nvarchar(16) COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tNVARCHAR_MAX_TEST nvarchar(MAX) COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tREAL_TEST real NULL,\n"
                    + "\tSMALLDATETIME_TEST smalldatetime NULL,\n"
                    + "\tSMALLINT_TEST smallint NULL,\n"
                    + "\tSMALLMONEY_TEST smallmoney NULL,\n"
                    + "\tSQL_VARIANT_TEST sql_variant NULL,\n"
                    + "\tTEXT_TEST text COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tTIME_TEST time NULL,\n"
                    + "\tTINYINT_TEST tinyint NULL,\n"
                    + "\tUNIQUEIDENTIFIER_TEST uniqueidentifier NULL,\n"
                    + "\tVARBINARY_TEST varbinary(255) NULL,\n"
                    + "\tVARBINARY_MAX_TEST varbinary(MAX) NULL,\n"
                    + "\tVARCHAR_TEST varchar(16) COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tVARCHAR_MAX_TEST varchar(MAX) COLLATE Chinese_PRC_CS_AS DEFAULT NULL NULL,\n"
                    + "\tXML_TEST xml NULL,\n"
                    + "\tUDT_TEST UDTDECIMAL NULL,\n"
                    + "\tCONSTRAINT PK_TEST_INDEX PRIMARY KEY (INT_IDENTITY_TEST)\n"
                    + ");";

    private static final String SINK_CREATE_SQL =
            "CREATE TABLE %s (\n"
                    + "\tINT_IDENTITY_TEST int NULL,\n"
                    + "\tBIGINT_TEST bigint NOT NULL,\n"
                    + "\tBINARY_TEST binary(255) NULL,\n"
                    + "\tBIT_TEST bit NULL,\n"
                    + "\tCHAR_TEST char(255) COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tDATE_TEST date NULL,\n"
                    + "\tDATETIME_TEST datetime NULL,\n"
                    + "\tDATETIME2_TEST datetime2 NULL,\n"
                    + "\tDATETIMEOFFSET_TEST datetimeoffset NULL,\n"
                    + "\tDECIMAL_TEST decimal(18,2) NULL,\n"
                    + "\tFLOAT_TEST float NULL,\n"
                    + "\tIMAGE_TEST image NULL,\n"
                    + "\tINT_TEST int NULL,\n"
                    + "\tMONEY_TEST money NULL,\n"
                    + "\tNCHAR_TEST nchar(1) COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tNTEXT_TEST ntext COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tNUMERIC_TEST numeric(18,2) NULL,\n"
                    + "\tNVARCHAR_TEST nvarchar(16) COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tNVARCHAR_MAX_TEST nvarchar(MAX) COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tREAL_TEST real NULL,\n"
                    + "\tSMALLDATETIME_TEST smalldatetime NULL,\n"
                    + "\tSMALLINT_TEST smallint NULL,\n"
                    + "\tSMALLMONEY_TEST smallmoney NULL,\n"
                    + "\tSQL_VARIANT_TEST sql_variant NULL,\n"
                    + "\tTEXT_TEST text COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tTIME_TEST time NULL,\n"
                    + "\tTINYINT_TEST tinyint NULL,\n"
                    + "\tUNIQUEIDENTIFIER_TEST uniqueidentifier NULL,\n"
                    + "\tVARBINARY_TEST varbinary(255) NULL,\n"
                    + "\tVARBINARY_MAX_TEST varbinary(MAX) NULL,\n"
                    + "\tVARCHAR_TEST varchar(16) COLLATE Chinese_PRC_CS_AS NULL,\n"
                    + "\tVARCHAR_MAX_TEST varchar(MAX) COLLATE Chinese_PRC_CS_AS DEFAULT NULL NULL,\n"
                    + "\tXML_TEST xml NULL,\n"
                    + "\tUDT_TEST UDTDECIMAL NULL\n"
                    + ");";

    private String username;

    private String password;

    /** A source {@code table_path} may name a view, not only a table. */
    @TestTemplate
    public void testViewAsSourceTablePath(TestContainer container) throws Exception {
        assertViewReadThroughTablePath(
                container,
                "/jdbc_sqlserver_view_source_to_sink.conf",
                createViewSql(),
                buildTableInfoWithSchema(SQLSERVER_SCHEMA, VIEW_SOURCE),
                buildTableInfoWithSchema(SQLSERVER_SCHEMA, VIEW_SINK));
    }

    @Test
    public void testCatalogResolvesView() throws Exception {
        assertCatalogResolvesView(
                new SqlServerCatalog(
                        "sqlserver",
                        jdbcCase.getUserName(),
                        jdbcCase.getPassword(),
                        SqlServerURLParser.parse(
                                jdbcCase.getJdbcUrl().replace(HOST, dbServer.getHost())),
                        SQLSERVER_SCHEMA,
                        null),
                createViewSql(),
                buildTableInfoWithSchema(SQLSERVER_SCHEMA, VIEW_SOURCE),
                TablePath.of(SQLSERVER_DATABASE, SQLSERVER_SCHEMA, VIEW_SOURCE),
                VIEW_COLUMNS);
    }

    @Override
    JdbcCase getJdbcCase() {
        Map<String, String> containerEnv = new HashMap<>();
        String jdbcUrl = String.format(SQLSERVER_URL, SQLSERVER_CONTAINER_PORT);
        Pair<String[], List<SeaTunnelRow>> testDataSet = initTestData();
        String[] fieldNames = testDataSet.getKey();

        String insertSql = insertTable("", SQLSERVER_SOURCE, fieldNames);

        return JdbcCase.builder()
                .dockerImage(SQLSERVER_IMAGE)
                .networkAliases(SQLSERVER_CONTAINER_HOST)
                .containerEnv(containerEnv)
                .driverClass(DRIVER_CLASS)
                .host(AbstractJdbcIT.HOST)
                .port(SQLSERVER_CONTAINER_PORT)
                .localPort(SQLSERVER_CONTAINER_PORT)
                .jdbcTemplate(SQLSERVER_URL)
                .jdbcUrl(jdbcUrl)
                .userName(username)
                .password(password)
                .database(SQLSERVER_DATABASE)
                .schema(SQLSERVER_SCHEMA)
                .sourceTable(SQLSERVER_SOURCE)
                .sinkTable(SQLSERVER_SINK)
                .catalogDatabase(SQLSERVER_CATALOG_DATABASE)
                .catalogSchema(SQLSERVER_SCHEMA)
                .catalogTable(SQLSERVER_SINK)
                .createSql(CREATE_SQL)
                .sinkCreateSql(SINK_CREATE_SQL)
                .configFile(CONFIG_FILE)
                .insertSql(insertSql)
                .testData(testDataSet)
                .tablePathFullName(TablePath.DEFAULT.getFullName())
                .build();
    }

    @Override
    protected void createSchemaIfNeeded() {
        // create user-defined type
        String sql = "CREATE TYPE UDTDECIMAL FROM decimal(12, 2);";
        try {
            connection.prepareStatement(sql).executeUpdate();
            createBulkCopySinkTable(connection);
        } catch (Exception e) {
            throw new SeaTunnelRuntimeException(
                    JdbcITErrorCode.CREATE_TABLE_FAILED, "Fail to execute sql " + sql, e);
        }
    }

    /**
     * Verifies default driver-mode bulk copy for values supported by every tested engine.
     *
     * <p>Spark's TIMESTAMP_TZ representation preserves offsets but truncates fractions past
     * milliseconds. The native-mode test covers seven-digit precision only where the engine can
     * transport it without loss.
     */
    @TestTemplate
    public void testSqlServerBulkCopyWritesByColumnName(TestContainer container) throws Exception {
        verifyBulkCopyWrite(
                container,
                BULK_COPY_DEFAULT_TEMPORAL_CONFIG,
                "2026-01-02T03:04:05.123+05:45",
                "03:04:05.123",
                123000000);
    }

    /**
     * Verifies native SQL Server temporal bulk copy through engines that preserve seven-digit
     * fractions.
     */
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason =
                    "Spark serializes TIMESTAMP_TZ through epoch milliseconds and cannot preserve "
                            + "the seven-digit precision asserted by this native-driver mode test.")
    @TestTemplate
    public void testSqlServerBulkCopyNativeTemporalModePreservesSevenDigits(TestContainer container)
            throws Exception {
        verifyBulkCopyWrite(
                container,
                BULK_COPY_NATIVE_TEMPORAL_CONFIG,
                "2026-01-02T03:04:05.1234567+05:45",
                "03:04:05.1234567",
                123456700);
    }

    /**
     * Verifies the executor's direct driver path preserves seven-digit temporal values
     * independently of engine serialization.
     */
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "This direct-driver test has no engine behavior; pipeline coverage is provided "
                            + "by the engine-aware bulk-copy tests.")
    @TestTemplate
    public void testSqlServerBulkCopyRawWriterPreservesSevenDigitTemporalValues(
            TestContainer container) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS dbo." + BULK_COPY_TEMPORAL_SINK);
            statement.execute(
                    "CREATE TABLE dbo."
                            + BULK_COPY_TEMPORAL_SINK
                            + " (OFFSET_VALUE datetimeoffset(7) NOT NULL, TIME_VALUE time(7) NOT NULL)");
            connection.commit();
        }
        try {
            List<Column> temporalColumns =
                    Arrays.asList(
                            PhysicalColumn.of(
                                    "OFFSET_VALUE",
                                    BasicType.OFFSET_DATE_TIME_TYPE,
                                    34L,
                                    7,
                                    false,
                                    null,
                                    null),
                            PhysicalColumn.of(
                                    "TIME_VALUE",
                                    LocalTimeType.LOCAL_TIME_TYPE,
                                    16L,
                                    7,
                                    false,
                                    null,
                                    null));
            SqlserverBulkCopyBatchStatementExecutor executor =
                    new SqlserverBulkCopyBatchStatementExecutor(
                            "dbo." + BULK_COPY_TEMPORAL_SINK, temporalColumns);
            executor.prepareStatements(connection);
            executor.addToBatch(
                    new SeaTunnelRow(
                            new Object[] {
                                OffsetDateTime.parse("2026-01-02T03:04:05.1234567+05:45"),
                                LocalTime.parse("03:04:05.1234567")
                            }));
            executor.executeBatch();
            connection.commit();
            assertTemporalValues(
                    BULK_COPY_TEMPORAL_SINK, "OFFSET_VALUE", "TIME_VALUE", "", 123456700);
        } finally {
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP TABLE IF EXISTS dbo." + BULK_COPY_TEMPORAL_SINK);
                connection.commit();
            } catch (SQLException e) {
                connection.rollback();
                throw e;
            }
        }
    }

    @Override
    Pair<String[], List<SeaTunnelRow>> initTestData() {
        String[] fieldNames =
                new String[] {
                    "BIGINT_TEST",
                    "BINARY_TEST",
                    "BIT_TEST",
                    "CHAR_TEST",
                    "DATE_TEST",
                    "DATETIME_TEST",
                    "DATETIME2_TEST",
                    "DATETIMEOFFSET_TEST",
                    "DECIMAL_TEST",
                    "FLOAT_TEST",
                    "IMAGE_TEST",
                    "INT_TEST",
                    "MONEY_TEST",
                    "NCHAR_TEST",
                    "NTEXT_TEST",
                    "NUMERIC_TEST",
                    "NVARCHAR_TEST",
                    "NVARCHAR_MAX_TEST",
                    "REAL_TEST",
                    "SMALLDATETIME_TEST",
                    "SMALLINT_TEST",
                    "SMALLMONEY_TEST",
                    "SQL_VARIANT_TEST",
                    "TEXT_TEST",
                    "TIME_TEST",
                    "TINYINT_TEST",
                    "UNIQUEIDENTIFIER_TEST",
                    "VARBINARY_TEST",
                    "VARBINARY_MAX_TEST",
                    "VARCHAR_TEST",
                    "VARCHAR_MAX_TEST",
                    "XML_TEST",
                    "UDT_TEST"
                };

        List<SeaTunnelRow> rows = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                (long) i, // BIGINT_TEST
                                new byte[255], // BINARY_TEST
                                i % 2 == 0, // BIT_TEST
                                "CharValue" + i, // CHAR_TEST
                                LocalDate.now(), // DATE_TEST
                                LocalDateTime.now(), // DATETIME_TEST
                                LocalDateTime.now(), // DATETIME2_TEST
                                OffsetDateTime.parse("2026-01-02T03:04:05.1234567+05:45")
                                        .plusSeconds(i), // DATETIMEOFFSET_TEST
                                new BigDecimal("123.45"), // DECIMAL_TEST
                                3.14f, // FLOAT_TEST
                                new byte[255], // IMAGE_TEST
                                42, // INT_TEST
                                new BigDecimal("567.89"), // MONEY_TEST
                                "N", // NCHAR_TEST
                                "NTextValue" + i, // NTEXT_TEST
                                new BigDecimal("987.65"), // NUMERIC_TEST
                                "NVarCharValue" + i, // NVARCHAR_TEST
                                "NVarCharMaxValue" + i, // NVARCHAR_MAX_TEST
                                2.71f, // REAL_TEST
                                LocalDateTime.now(), // SMALLDATETIME_TEST
                                (short) 123, // SMALLINT_TEST
                                new BigDecimal("456.78"), // SMALLMONEY_TEST
                                "SQL Variant Value" + i, // SQL_VARIANT_TEST
                                "TextValue" + i, // TEXT_TEST
                                LocalTime.now(), // TIME_TEST
                                (short) 5, // TINYINT_TEST
                                UUID.randomUUID(), // UNIQUEIDENTIFIER_TEST
                                new byte[255], // VARBINARY_TEST
                                new byte[8000], // VARBINARY_MAX_TEST
                                "VarCharValue" + i, // VARCHAR_TEST
                                "VarCharMaxValue" + i, // VARCHAR_MAX_TEST
                                "<xml>Test" + i + "</xml>", // XML_TEST
                                new BigDecimal("123.45") // UDT_TEST
                            });
            rows.add(row);
        }

        return Pair.of(fieldNames, rows);
    }

    /**
     * Scale-zero null declarations split a batch into many round trips even though values are
     * correct. Count server response packets instead of asserting a machine-dependent duration.
     */
    @Test
    public void testNullableDecimalBatchRetainsScale() throws Exception {
        String table = "dbo.decimal_batch_" + UUID.randomUUID().toString().replace("-", "");
        connection.setAutoCommit(false);
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE "
                            + table
                            + " (id INT PRIMARY KEY, amount DECIMAL(20,4), fractional DECIMAL(38,38), over_scale DECIMAL(20,4), negative_scale DECIMAL(20,4))");
            connection.commit();
        }
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("id")
                                        .dataType(BasicType.INT_TYPE)
                                        .nullable(false)
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("amount")
                                        .dataType(new DecimalType(20, 4))
                                        .sourceType("DECIMAL(20,4)")
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("fractional")
                                        .dataType(new DecimalType(38, 38))
                                        .sourceType("DECIMAL(38,38)")
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("over_scale")
                                        .dataType(new DecimalType(76, 39))
                                        .sourceType("DECIMAL(20,4)")
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("negative_scale")
                                        .dataType(new DecimalType(76, -2))
                                        .sourceType("NUMERIC(20,4)")
                                        .build())
                        .build();
        String[] modes = {"insert", "merge", "fallback"};
        for (int phase = 0; phase < modes.length; phase++) {
            JdbcConnectionConfig connectionConfig = decimalBatchConnectionConfig();
            SimpleJdbcConnectionProvider provider =
                    new SimpleJdbcConnectionProvider(connectionConfig);
            JdbcSinkConfig config =
                    JdbcSinkConfig.builder()
                            .jdbcConnectionConfig(connectionConfig)
                            .database(connection.getCatalog())
                            .table(table)
                            .primaryKeys(
                                    phase == 0
                                            ? Collections.emptyList()
                                            : Collections.singletonList("id"))
                            .enableUpsert("merge".equals(modes[phase]))
                            .build();
            JdbcOutputFormat format =
                    new JdbcOutputFormatBuilder(
                                    new SqlServerDialect(), provider, config, schema, schema)
                            .commitOnFlush(true)
                            .build();
            try (AutoCloseable cleanup = format::close) {
                format.open();
                long before = sqlServerResponsePacketCount(provider.getConnection());
                for (int id = 1; id <= 1000; id++) {
                    SeaTunnelRow row = decimalBatchRow(id, phase);
                    // With upsert disabled, row kind chooses INSERT versus UPDATE.
                    if (phase > 0) {
                        row.setRowKind(RowKind.UPDATE_AFTER);
                    }
                    format.writeRecord(row);
                }
                format.flush();
                long packets = sqlServerResponsePacketCount(provider.getConnection()) - before;
                if (phase == 0) {
                    Assertions.assertTrue(
                            packets <= 80,
                            "Ten decimal batches should not fragment at null transitions; response packets="
                                    + packets);
                }
            }
            try (Statement statement = connection.createStatement();
                    ResultSet rows =
                            statement.executeQuery(
                                    "SELECT id,amount,fractional,over_scale,negative_scale FROM "
                                            + table
                                            + " ORDER BY id")) {
                for (int id = 1; id <= 1000; id++) {
                    Assertions.assertTrue(rows.next(), "Missing decimal row " + id);
                    SeaTunnelRow expected = decimalBatchRow(id, phase);
                    Assertions.assertEquals(id, rows.getInt(1));
                    Assertions.assertEquals(expected.getField(1), rows.getBigDecimal(2));
                    Assertions.assertEquals(expected.getField(2), rows.getBigDecimal(3));
                    Assertions.assertNull(rows.getBigDecimal(4));
                    Assertions.assertNull(rows.getBigDecimal(5));
                }
                Assertions.assertFalse(rows.next(), "Unexpected decimal rows");
            }
        }
    }

    /**
     * Protects custom expression inference even when destination metadata is supplied to the
     * builder. Generated decimal null typing must not change the accepted ISNULL fallback result.
     */
    @Test
    public void testCustomSqlPreservesDecimalNullInference() throws Exception {
        String table = "dbo.decimal_custom_" + UUID.randomUUID().toString().replace("-", "");
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE "
                            + table
                            + " (id INT PRIMARY KEY, formatted NVARCHAR(64), amount DECIMAL(20,4))");
            connection.commit();
        }
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("id")
                                        .dataType(BasicType.INT_TYPE)
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("amount")
                                        .dataType(new DecimalType(20, 4))
                                        .sourceType("DECIMAL(20,4)")
                                        .build())
                        .build();
        JdbcConnectionConfig connectionConfig = decimalBatchConnectionConfig();
        JdbcSinkConfig config =
                JdbcSinkConfig.builder()
                        .jdbcConnectionConfig(connectionConfig)
                        .table(table)
                        .simpleSql(
                                "INSERT INTO "
                                        + table
                                        + " (id,formatted) VALUES (:id,ISNULL(:amount,'fallback'))")
                        .build();
        JdbcOutputFormat format =
                new JdbcOutputFormatBuilder(
                                new SqlServerDialect(),
                                new SimpleJdbcConnectionProvider(connectionConfig),
                                config,
                                schema,
                                schema)
                        .commitOnFlush(true)
                        .build();
        try (AutoCloseable cleanup = format::close) {
            format.open();
            for (int id = 1; id <= 3; id++) {
                format.writeRecord(new SeaTunnelRow(new Object[] {id, null}));
            }
            format.flush();
        }
        try (Statement statement = connection.createStatement();
                ResultSet rows =
                        statement.executeQuery(
                                "SELECT id,formatted FROM " + table + " ORDER BY id")) {
            for (int id = 1; id <= 3; id++) {
                Assertions.assertTrue(rows.next());
                Assertions.assertEquals(id, rows.getInt(1));
                Assertions.assertEquals("fallback", rows.getString(2));
            }
            Assertions.assertFalse(rows.next());
        }
    }

    /**
     * Preserves accepted logical decimal null writes to DATE and unknown destination types. Only
     * confirmed decimal destinations may receive the generated statement's scaled decimal null.
     */
    @Test
    public void testGeneratedSqlPreservesNullForDifferentTargetType() throws Exception {
        String table = "dbo.decimal_null_target_" + UUID.randomUUID().toString().replace("-", "");
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE "
                            + table
                            + " (id INT PRIMARY KEY, as_date DATE, unknown_date DATE)");
            connection.commit();
        }
        TableSchema sourceSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("id")
                                        .dataType(BasicType.INT_TYPE)
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("as_date")
                                        .dataType(new DecimalType(20, 4))
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("unknown_date")
                                        .dataType(new DecimalType(20, 4))
                                        .build())
                        .build();
        TableSchema targetSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("id")
                                        .dataType(BasicType.INT_TYPE)
                                        .sourceType("INT")
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("as_date")
                                        .dataType(LocalTimeType.LOCAL_DATE_TYPE)
                                        .sourceType("DATE")
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("unknown_date")
                                        .dataType(LocalTimeType.LOCAL_DATE_TYPE)
                                        .build())
                        .build();
        JdbcConnectionConfig connectionConfig = decimalBatchConnectionConfig();
        JdbcSinkConfig config =
                JdbcSinkConfig.builder()
                        .jdbcConnectionConfig(connectionConfig)
                        .database(connection.getCatalog())
                        .table(table)
                        .enableUpsert(false)
                        .build();
        JdbcOutputFormat format =
                new JdbcOutputFormatBuilder(
                                new SqlServerDialect(),
                                new SimpleJdbcConnectionProvider(connectionConfig),
                                config,
                                sourceSchema,
                                targetSchema)
                        .commitOnFlush(true)
                        .build();
        try (AutoCloseable cleanup = format::close) {
            format.open();
            for (int id = 1; id <= 3; id++) {
                format.writeRecord(new SeaTunnelRow(new Object[] {id, null, null}));
            }
            format.flush();
        }
        try (Statement statement = connection.createStatement();
                ResultSet rows =
                        statement.executeQuery(
                                "SELECT id,as_date,unknown_date FROM " + table + " ORDER BY id")) {
            for (int id = 1; id <= 3; id++) {
                Assertions.assertTrue(rows.next());
                Assertions.assertEquals(id, rows.getInt(1));
                Assertions.assertNull(rows.getDate(2));
                Assertions.assertNull(rows.getDate(3));
            }
            Assertions.assertFalse(rows.next());
        }
    }

    @Override
    GenericContainer<?> initContainer() {
        DockerImageName imageName = DockerImageName.parse(SQLSERVER_IMAGE);

        MSSQLServerContainer<?> container =
                new MSSQLServerContainer<>(imageName)
                        .withNetwork(TestSuiteBase.NETWORK)
                        .withNetworkAliases(SQLSERVER_CONTAINER_HOST)
                        .acceptLicense()
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger(SQLSERVER_IMAGE)));

        try {
            Class.forName(container.getDriverClassName());
        } catch (ClassNotFoundException e) {
            throw new SeaTunnelRuntimeException(
                    JdbcITErrorCode.DRIVER_NOT_FOUND, "Not found suitable driver for mssql", e);
        }

        username = container.getUsername();
        password = container.getPassword();

        return container;
    }

    @Override
    public String quoteIdentifier(String field) {
        return "[" + field + "]";
    }

    @Override
    public void clearTable(String schema, String table) {
        // do nothing.
    }

    @Override
    protected String buildTableInfoWithSchema(String database, String schema, String table) {
        return buildTableInfoWithSchema(schema, table);
    }

    @Override
    protected void initCatalog() {
        catalog =
                new SqlServerCatalog(
                        "sqlserver",
                        jdbcCase.getUserName(),
                        jdbcCase.getPassword(),
                        SqlServerURLParser.parse(
                                jdbcCase.getJdbcUrl().replace(HOST, dbServer.getHost())),
                        SQLSERVER_SCHEMA,
                        null);
        catalog.open();
    }

    @Test
    public void testCatalog() {
        TablePath tablePathSqlserver = TablePath.of("master", "dbo", "source");
        TablePath tablePathSqlserverSink = TablePath.of("master", "dbo", "sink_lw");
        SqlServerCatalog sqlServerCatalog = (SqlServerCatalog) catalog;
        // add comment
        sqlServerCatalog.executeSql(
                tablePathSqlserver,
                "execute sp_addextendedproperty 'MS_Description','\"#¥%……&*();\\\\;'',,..``````//''@Xx''\\''\"','user','dbo','table','source','column','BIGINT_TEST';");
        CatalogTable catalogTable = sqlServerCatalog.getTable(tablePathSqlserver);
        // sink tableExists ?
        boolean tableExistsBefore = sqlServerCatalog.tableExists(tablePathSqlserverSink);
        Assertions.assertFalse(tableExistsBefore);
        // create table
        sqlServerCatalog.createTable(tablePathSqlserverSink, catalogTable, true);
        boolean tableExistsAfter = sqlServerCatalog.tableExists(tablePathSqlserverSink);
        Assertions.assertTrue(tableExistsAfter);
        // comment
        final CatalogTable sinkTable = sqlServerCatalog.getTable(tablePathSqlserverSink);
        Assertions.assertEquals(
                sinkTable.getTableSchema().getColumns().get(1).getComment(),
                "\"#¥%……&*();\\\\;',,..``````//'@Xx'\\'\"");
        // isExistsData ?
        boolean existsDataBefore = sqlServerCatalog.isExistsData(tablePathSqlserverSink);
        Assertions.assertFalse(existsDataBefore);
        // insert one data
        sqlServerCatalog.executeSql(
                tablePathSqlserverSink,
                "insert into sink_lw(INT_IDENTITY_TEST, BIGINT_TEST) values(1, 12)");
        boolean existsDataAfter = sqlServerCatalog.isExistsData(tablePathSqlserverSink);
        Assertions.assertTrue(existsDataAfter);
        // truncateTable
        sqlServerCatalog.truncateTable(tablePathSqlserverSink, true);
        Assertions.assertFalse(sqlServerCatalog.isExistsData(tablePathSqlserverSink));
        // drop table
        sqlServerCatalog.dropTable(tablePathSqlserverSink, true);
        Assertions.assertFalse(sqlServerCatalog.tableExists(tablePathSqlserverSink));
        // database name that must be quoted
        TablePath specialTablePath = TablePath.of("test-db", "dbo", "sink_lw");
        sqlServerCatalog.createDatabase(specialTablePath, true);
        try {
            sqlServerCatalog.createTable(specialTablePath, catalogTable, true);
            Assertions.assertTrue(sqlServerCatalog.tableExists(specialTablePath));
            sqlServerCatalog.dropTable(specialTablePath, true);
            Assertions.assertFalse(sqlServerCatalog.tableExists(specialTablePath));
        } finally {
            sqlServerCatalog.dropDatabase(specialTablePath, true);
        }
        sqlServerCatalog.close();
    }

    /**
     * SQL Server reports type names in lower case, for example {@code int} or {@code datetime2}.
     * Under {@code tr-TR} and {@code az-AZ}, upper casing them with the default locale gave {@code
     * İNT}, which matched no type, so reading the table from the catalog failed. The catalog is
     * created under the locale too, so the URL is also parsed there.
     */
    @Test
    public void testCatalogReadsColumnTypesUnderTurkishLocale() throws SQLException {
        String tableName = "locale_type_source";
        Locale[] saved = {
            Locale.getDefault(),
            Locale.getDefault(Locale.Category.FORMAT),
            Locale.getDefault(Locale.Category.DISPLAY)
        };
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE [dbo].["
                            + tableName
                            + "] ([c_int] int, [c_bigint] bigint, [c_datetime2] datetime2)");
            // The shared connection does not auto commit, and the catalog reads the table
            // through its own connection, which waits on an uncommitted CREATE TABLE.
            connection.commit();
            try {
                for (Locale locale :
                        new Locale[] {new Locale("tr", "TR"), new Locale("az", "AZ")}) {
                    // Upper casing "i" gives a dotted capital I under these locales.
                    Locale.setDefault(locale);
                    try (SqlServerCatalog localeCatalog =
                            new SqlServerCatalog(
                                    "sqlserver",
                                    jdbcCase.getUserName(),
                                    jdbcCase.getPassword(),
                                    SqlServerURLParser.parse(
                                            jdbcCase.getJdbcUrl()
                                                    .replace(HOST, dbServer.getHost())),
                                    SQLSERVER_SCHEMA,
                                    null)) {
                        localeCatalog.open();
                        TableSchema tableSchema =
                                localeCatalog
                                        .getTable(
                                                TablePath.of(
                                                        SQLSERVER_DATABASE,
                                                        SQLSERVER_SCHEMA,
                                                        tableName))
                                        .getTableSchema();
                        Assertions.assertEquals(
                                BasicType.INT_TYPE,
                                tableSchema.getColumn("c_int").getDataType(),
                                locale.toString());
                        Assertions.assertEquals(
                                BasicType.LONG_TYPE,
                                tableSchema.getColumn("c_bigint").getDataType(),
                                locale.toString());
                        Assertions.assertEquals(
                                LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                tableSchema.getColumn("c_datetime2").getDataType(),
                                locale.toString());
                    }
                }
            } finally {
                // The base locale first, because setting it overwrites both category defaults.
                Locale.setDefault(saved[0]);
                Locale.setDefault(Locale.Category.FORMAT, saved[1]);
                Locale.setDefault(Locale.Category.DISPLAY, saved[2]);
                statement.execute("DROP TABLE IF EXISTS [dbo].[" + tableName + "]");
                connection.commit();
            }
        }
    }

    private void verifyBulkCopyWrite(
            TestContainer container,
            String configFile,
            String offsetDateTime,
            String time,
            int expectedNanos)
            throws Exception {
        Map<Integer, String[]> originalTemporalValues = new LinkedHashMap<>();
        try (Statement statement = connection.createStatement();
                ResultSet rows =
                        statement.executeQuery(
                                "SELECT INT_IDENTITY_TEST, CAST(DATETIME2_TEST AS VARCHAR(27)), "
                                        + "CAST(DATETIMEOFFSET_TEST AS VARCHAR(40)), "
                                        + "CAST(TIME_TEST AS VARCHAR(16)) FROM dbo.source")) {
            while (rows.next()) {
                originalTemporalValues.put(
                        rows.getInt(1),
                        new String[] {rows.getString(2), rows.getString(3), rows.getString(4)});
            }
        }
        super.clearTable(SQLSERVER_SCHEMA, "test_copy_sink");
        try {
            try (PreparedStatement seed =
                    connection.prepareStatement(
                            "UPDATE dbo.source SET DATETIME2_TEST = CAST(? AS DATETIME2(7)), "
                                    + "DATETIMEOFFSET_TEST = CAST(? AS DATETIMEOFFSET(7)), "
                                    + "TIME_TEST = CAST(? AS TIME(7))")) {
                seed.setString(1, SPARK_COMPATIBLE_DATETIME2);
                seed.setString(2, offsetDateTime);
                seed.setString(3, time);
                Assertions.assertEquals(100, seed.executeUpdate());
                connection.commit();
            }
            Container.ExecResult result = container.executeJob(configFile);
            Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
            String[] fields = BULK_COPY_COLUMNS.split(", ");
            Object[] expected;
            try (Statement statement = connection.createStatement();
                    ResultSet rows =
                            statement.executeQuery(
                                    "SELECT "
                                            + BULK_COPY_COLUMNS
                                            + " FROM dbo.source ORDER BY INT_IDENTITY_TEST")) {
                expected = toArrayResult(rows, fields);
            }
            Assertions.assertEquals(100, expected.length, "source fixture must be populated");
            Object[] actual;
            try (Statement statement = connection.createStatement();
                    ResultSet rows =
                            statement.executeQuery(
                                    "SELECT "
                                            + BULK_COPY_COLUMNS
                                            + " FROM dbo.test_copy_sink ORDER BY INT_IDENTITY_TEST")) {
                actual = toArrayResult(rows, fields);
            }
            Assertions.assertArrayEquals(
                    expected, actual, "bulk-copy target must preserve every selected value");
            assertDateTime2Precision("test_copy_sink", " WHERE INT_IDENTITY_TEST = 1");
            assertTemporalValues(
                    "test_copy_sink",
                    "DATETIMEOFFSET_TEST",
                    "TIME_TEST",
                    " WHERE INT_IDENTITY_TEST = 1",
                    expectedNanos);
            try (Statement statement = connection.createStatement();
                    ResultSet rows =
                            statement.executeQuery(
                                    "SELECT COUNT(*) FROM dbo.test_copy_sink WHERE EXTRA_DEFAULT_TEST = 'bulk-default'")) {
                Assertions.assertTrue(rows.next());
                Assertions.assertEquals(
                        100, rows.getInt(1), "omitted destination column must use its default");
            }
        } finally {
            // Text CAST avoids losing fractions through JDBC temporal conversion and isolates other
            // templates.
            try (PreparedStatement restore =
                    connection.prepareStatement(
                            "UPDATE dbo.source SET DATETIME2_TEST = CAST(? AS DATETIME2(7)), "
                                    + "DATETIMEOFFSET_TEST = CAST(? AS DATETIMEOFFSET(7)), "
                                    + "TIME_TEST = CAST(? AS TIME(7)) WHERE INT_IDENTITY_TEST = ?")) {
                for (Map.Entry<Integer, String[]> original : originalTemporalValues.entrySet()) {
                    restore.setString(1, original.getValue()[0]);
                    restore.setString(2, original.getValue()[1]);
                    restore.setString(3, original.getValue()[2]);
                    restore.setInt(4, original.getKey());
                    restore.addBatch();
                }
                restore.executeBatch();
                connection.commit();
            } catch (SQLException e) {
                connection.rollback();
                throw e;
            } finally {
                super.clearTable(SQLSERVER_SCHEMA, "test_copy_sink");
            }
        }
    }

    private void assertDateTime2Precision(String table, String filter) throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet rows =
                        statement.executeQuery(
                                "SELECT DATEPART(NANOSECOND, DATETIME2_TEST) FROM dbo."
                                        + table
                                        + filter)) {
            Assertions.assertTrue(rows.next());
            Assertions.assertEquals(
                    247571000,
                    rows.getInt(1),
                    "datetime2 precision must remain representable by every tested engine");
        }
    }

    private void assertTemporalValues(
            String table,
            String offsetDateTimeColumn,
            String timeColumn,
            String filter,
            int expectedNanos)
            throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet rows =
                        statement.executeQuery(
                                "SELECT DATEPART(TZOFFSET, "
                                        + offsetDateTimeColumn
                                        + "), DATEPART(NANOSECOND, "
                                        + offsetDateTimeColumn
                                        + "), DATEPART(NANOSECOND, "
                                        + timeColumn
                                        + ") "
                                        + "FROM dbo."
                                        + table
                                        + filter)) {
            Assertions.assertTrue(rows.next());
            assertTemporalValues(rows, expectedNanos);
        }
    }

    private void assertTemporalValues(ResultSet rows, int expectedNanos) throws SQLException {
        Assertions.assertEquals(345, rows.getInt(1), "non-hour offset must be preserved");
        Assertions.assertEquals(
                expectedNanos, rows.getInt(2), "datetimeoffset fraction must be preserved");
        Assertions.assertEquals(expectedNanos, rows.getInt(3), "time fraction must be preserved");
    }

    /**
     * Creates the destination for the bulk-copy fixture's selected SQL Server types.
     *
     * <p>The leading default column is deliberately absent from the source projection.
     */
    private void createBulkCopySinkTable(Connection connection) throws SQLException {
        String createSql =
                "CREATE TABLE \"dbo\".\"test_copy_sink\" (\n"
                        + "    EXTRA_DEFAULT_TEST varchar(20) NOT NULL DEFAULT 'bulk-default',\n"
                        + "    INT_IDENTITY_TEST int IDENTITY(1,1) NOT NULL,\n"
                        + "    BIGINT_TEST bigint NOT NULL,\n"
                        + "    BINARY_TEST binary(255) NULL,\n"
                        + "    BIT_TEST bit NULL,\n"
                        + "    CHAR_TEST char(255) COLLATE Chinese_PRC_CS_AS NULL,\n"
                        + "    DATE_TEST date NULL,\n"
                        + "    DATETIME_TEST datetime NULL,\n"
                        + "    DATETIME2_TEST datetime2 NULL,\n"
                        + "    DECIMAL_TEST decimal(18,2) NULL,\n"
                        + "    FLOAT_TEST float NULL,\n"
                        + "    INT_TEST int NULL,\n"
                        + "    MONEY_TEST money NULL,\n"
                        + "    NCHAR_TEST nchar(1) COLLATE Chinese_PRC_CS_AS NULL,\n"
                        + "    NUMERIC_TEST numeric(18,2) NULL,\n"
                        + "    NVARCHAR_TEST nvarchar(16) COLLATE Chinese_PRC_CS_AS NULL,\n"
                        + "    REAL_TEST real NULL,\n"
                        + "    SMALLINT_TEST smallint NULL,\n"
                        + "    SMALLMONEY_TEST smallmoney NULL,\n"
                        + "    TIME_TEST time NULL,\n"
                        + "    TINYINT_TEST tinyint NULL,\n"
                        + "    VARBINARY_TEST varbinary(255) NULL,\n"
                        + "    VARCHAR_TEST varchar(16) COLLATE Chinese_PRC_CS_AS NULL,\n"
                        + "    DATETIMEOFFSET_TEST datetimeoffset NULL,\n"
                        + "    IMAGE_TEST image NULL,\n"
                        + "    NTEXT_TEST ntext COLLATE Chinese_PRC_CS_AS NULL,\n"
                        + "    NVARCHAR_MAX_TEST nvarchar(MAX) COLLATE Chinese_PRC_CS_AS NULL,\n"
                        + "    TEXT_TEST text COLLATE Chinese_PRC_CS_AS NULL,\n"
                        + "    UNIQUEIDENTIFIER_TEST uniqueidentifier NULL,\n"
                        + "    VARBINARY_MAX_TEST varbinary(MAX) NULL,\n"
                        + "    VARCHAR_MAX_TEST varchar(MAX) COLLATE Chinese_PRC_CS_AS NULL,\n"
                        + "    XML_TEST xml NULL,\n"
                        + "    UDT_TEST UDTDECIMAL NULL,\n"
                        + "    CONSTRAINT PK_TEST_INDEX2 PRIMARY KEY (INT_IDENTITY_TEST)\n"
                        + ");";
        try (Statement statement = connection.createStatement()) {
            statement.execute(createSql);
        }
    }

    private String createViewSql() {
        return "CREATE OR ALTER VIEW "
                + buildTableInfoWithSchema(SQLSERVER_SCHEMA, VIEW_SOURCE)
                + " AS SELECT "
                + String.join(", ", VIEW_COLUMNS)
                + " FROM "
                + buildTableInfoWithSchema(SQLSERVER_SCHEMA, SQLSERVER_SOURCE);
    }

    private JdbcConnectionConfig decimalBatchConnectionConfig() {
        return JdbcConnectionConfig.builder()
                .url(jdbcCase.getJdbcUrl().replace(HOST, dbServer.getHost()))
                .driverName(DRIVER_CLASS)
                .username(jdbcCase.getUserName())
                .password(jdbcCase.getPassword())
                .autoCommit(false)
                .batchSize(100)
                .batchIntervalMs(0)
                .maxRetries(0)
                .build();
    }

    /**
     * Exercises independent null transitions, high-precision values and the supported scale limit.
     */
    private SeaTunnelRow decimalBatchRow(int id, int phase) {
        BigDecimal amount = (id + phase) % 2 == 0 ? null : new BigDecimal("1234567890123456.1234");
        if (amount != null && (id + phase) % 4 == 3) {
            amount = amount.negate();
        }
        BigDecimal fractional = (id + phase) % 3 == 0 ? null : BigDecimal.valueOf(id + phase, 38);
        return new SeaTunnelRow(new Object[] {id, amount, fractional, null, null});
    }

    /**
     * The dedicated connection's response packets expose extra driver round trips without timing.
     */
    private long sqlServerResponsePacketCount(Connection writerConnection) throws SQLException {
        try (Statement statement = writerConnection.createStatement();
                ResultSet result =
                        statement.executeQuery(
                                "SELECT num_writes FROM sys.dm_exec_connections WHERE session_id=@@SPID")) {
            Assertions.assertTrue(result.next(), "SQL Server connection statistics unavailable");
            return result.getLong(1);
        }
    }
}
