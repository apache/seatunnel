/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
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
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.e2e.common.TestSuiteBase;

import org.junit.jupiter.api.Assertions;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.DockerLoggerFactory;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

public class JdbcSybaseIT extends AbstractJdbcIT {

    // Pinned by digest (the v2 tag), ASE 15.7 ESD#01. Startup is bounded by withStartupTimeout
    // below.
    private static final String SYBASE_IMAGE =
            "ifnazar/sybase_15_7@sha256:fff62146ddfdc35e3b9d948ac75fdd14a3dd70f9c27343374321d5cbfe68f513";
    private static final String SYBASE_CONTAINER_HOST = "sybase";
    private static final String SYBASE_SOURCE = "source_table";
    private static final String SYBASE_SINK = "sink_table";
    private static final String SYBASE_DATABASE = "master";
    private static final String SYBASE_SCHEMA = "dbo";
    private static final int SYBASE_CONTAINER_PORT = 5000;
    private static final String SYBASE_URL =
            "jdbc:jtds:sybase://" + AbstractJdbcIT.HOST + ":%s/" + SYBASE_DATABASE;
    private static final String DRIVER_CLASS = "net.sourceforge.jtds.jdbc.Driver";
    private static final List<String> CONFIG_FILE =
            Lists.newArrayList(
                    "/jdbc_sybase_source_and_assert.conf",
                    "/jdbc_sybase_source_table_path_and_assert.conf",
                    "/jdbc_sybase_source_table_list_and_assert.conf");

    private static final String CREATE_SQL =
            "CREATE TABLE %s (\n"
                    + "\tINT_TEST int NOT NULL,\n"
                    + "\tBIGINT_TEST bigint NULL,\n"
                    + "\tBIT_TEST bit NOT NULL,\n"
                    + "\tCHAR_TEST char(255) NULL,\n"
                    + "\tDATE_TEST date NULL,\n"
                    + "\tDATETIME_TEST datetime NULL,\n"
                    + "\tDECIMAL_TEST decimal(18,2) NULL,\n"
                    + "\tFLOAT_TEST float NULL,\n"
                    + "\tMONEY_TEST money NULL,\n"
                    + "\tNUMERIC_TEST numeric(18,2) NULL,\n"
                    + "\tREAL_TEST real NULL,\n"
                    + "\tSMALLDATETIME_TEST smalldatetime NULL,\n"
                    + "\tSMALLINT_TEST smallint NULL,\n"
                    + "\tTEXT_TEST text NULL,\n"
                    + "\tTIME_TEST time NULL,\n"
                    + "\tTINYINT_TEST tinyint NULL,\n"
                    + "\tVARCHAR_TEST varchar(255) NULL\n"
                    + ")";

    private static final String SINK_CREATE_SQL = CREATE_SQL;

    private String username;
    private String password;

    @Override
    JdbcCase getJdbcCase() {
        Map<String, String> containerEnv = new HashMap<>();
        String jdbcUrl = String.format(SYBASE_URL, SYBASE_CONTAINER_PORT);
        Pair<String[], List<SeaTunnelRow>> testDataSet = initTestData();
        String[] fieldNames = testDataSet.getKey();

        String insertSql = insertTable(SYBASE_SCHEMA, SYBASE_SOURCE, fieldNames);

        return JdbcCase.builder()
                .dockerImage(SYBASE_IMAGE)
                .networkAliases(SYBASE_CONTAINER_HOST)
                .containerEnv(containerEnv)
                .driverClass(DRIVER_CLASS)
                .host(AbstractJdbcIT.HOST)
                .port(SYBASE_CONTAINER_PORT)
                .localPort(SYBASE_CONTAINER_PORT)
                .jdbcTemplate(SYBASE_URL)
                .jdbcUrl(jdbcUrl)
                .userName(username)
                .password(password)
                .database(SYBASE_DATABASE)
                .schema(SYBASE_SCHEMA)
                .sourceTable(SYBASE_SOURCE)
                .sinkTable(SYBASE_SINK)
                .createSql(CREATE_SQL)
                .sinkCreateSql(SINK_CREATE_SQL)
                .configFile(CONFIG_FILE)
                .insertSql(insertSql)
                .testData(testDataSet)
                .tablePathFullName(
                        TablePath.of(SYBASE_DATABASE, SYBASE_SCHEMA, SYBASE_SOURCE).getFullName())
                .build();
    }

    @Override
    protected void verifyQueryCatalogTable(CatalogTable catalogTable) {
        super.verifyQueryCatalogTable(catalogTable);
        Map<String, Column> columns =
                catalogTable.getTableSchema().getColumns().stream()
                        .collect(Collectors.toMap(Column::getName, Function.identity()));
        Assertions.assertEquals(17, columns.size());

        Column intColumn = columns.get("INT_TEST");
        Assertions.assertNotNull(intColumn);
        Assertions.assertEquals(BasicType.INT_TYPE, intColumn.getDataType());

        Column decimalColumn = columns.get("DECIMAL_TEST");
        Assertions.assertNotNull(decimalColumn);
        Assertions.assertEquals(new DecimalType(18, 2), decimalColumn.getDataType());
        Assertions.assertEquals(Integer.valueOf(2), decimalColumn.getScale());

        Column varcharColumn = columns.get("VARCHAR_TEST");
        Assertions.assertNotNull(varcharColumn);
        Assertions.assertEquals(BasicType.STRING_TYPE, varcharColumn.getDataType());
        Assertions.assertEquals(Long.valueOf(255L), varcharColumn.getColumnLength());
    }

    @Override
    protected void createSchemaIfNeeded() {
        // No custom user-defined type creation needed for V1 Sybase scope
    }

    @Override
    String driverUrl() {
        return "https://repo1.maven.org/maven2/net/sourceforge/jtds/jtds/1.3.1/jtds-1.3.1.jar";
    }

    @Override
    Pair<String[], List<SeaTunnelRow>> initTestData() {
        String[] fieldNames =
                new String[] {
                    "INT_TEST",
                    "BIGINT_TEST",
                    "BIT_TEST",
                    "CHAR_TEST",
                    "DATE_TEST",
                    "DATETIME_TEST",
                    "DECIMAL_TEST",
                    "FLOAT_TEST",
                    "MONEY_TEST",
                    "NUMERIC_TEST",
                    "REAL_TEST",
                    "SMALLDATETIME_TEST",
                    "SMALLINT_TEST",
                    "TEXT_TEST",
                    "TIME_TEST",
                    "TINYINT_TEST",
                    "VARCHAR_TEST"
                };

        List<SeaTunnelRow> rows = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                i, // INT_TEST
                                (long) i, // BIGINT_TEST
                                i % 2 == 0, // BIT_TEST
                                "CharValue" + i, // CHAR_TEST
                                java.sql.Date.valueOf(LocalDate.now()), // DATE_TEST
                                java.sql.Timestamp.valueOf(
                                        LocalDateTime.of(2026, 1, 2, 3, 4, 5)), // DATETIME_TEST
                                new BigDecimal("123.45"), // DECIMAL_TEST
                                3.14d, // FLOAT_TEST
                                new BigDecimal("567.89"), // MONEY_TEST
                                new BigDecimal("987.65"), // NUMERIC_TEST
                                2.71f, // REAL_TEST
                                java.sql.Timestamp.valueOf(
                                        LocalDateTime.now().withNano(0)), // SMALL DATETIME_TEST
                                (short) 123, // SMALLINT_TEST
                                "TextValue" + i, // TEXT_TEST
                                java.sql.Time.valueOf(LocalTime.now()), // TIME_TEST
                                (short) 5, // TINYINT_TEST
                                "VarCharValue" + i // VARCHAR_TEST
                            });
            rows.add(row);
        }

        return Pair.of(fieldNames, rows);
    }

    @Override
    GenericContainer<?> initContainer() {
        GenericContainer<?> container =
                new GenericContainer<>(DockerImageName.parse(SYBASE_IMAGE))
                        .withNetwork(TestSuiteBase.NETWORK)
                        .withNetworkAliases(SYBASE_CONTAINER_HOST)
                        .withCreateContainerCmdModifier(cmd -> cmd.withHostName("dksybase"))
                        .withCommand("bash", "/sybase/start")
                        .withStartupTimeout(Duration.ofMinutes(5))
                        .withLogConsumer(
                                new Slf4jLogConsumer(DockerLoggerFactory.getLogger(SYBASE_IMAGE)));

        // No fixed host port binding: AbstractJdbcIT remaps the JDBC URL to the mapped port.
        container.withExposedPorts(SYBASE_CONTAINER_PORT);
        container.withPrivilegedMode(true);

        username = "sa";
        password = "password";

        return container;
    }

    @Override
    public String quoteIdentifier(String field) {
        return "\"" + field + "\"";
    }

    @Override
    protected String buildTableInfoWithSchema(String database, String schema, String table) {
        return buildTableInfoWithSchema(schema, table);
    }

    @Override
    protected void clearTable(String database, String schema, String table) {
        // ASE qualifies tables as owner.table, and TRUNCATE TABLE does not accept quoted
        // owner.table names, so truncate dbo.sink_table unquoted.
        try (Statement statement = connection.createStatement()) {
            statement.execute("TRUNCATE TABLE " + schema + "." + table);
            connection.commit();
        } catch (SQLException e) {
            throw new SeaTunnelRuntimeException(JdbcITErrorCode.CLEAR_TABLE_FAILED, e);
        }
    }
}
